"""DRF-style views.

    class EchoView(APIView):
        permission_classes = [authed]
        rate = "30/min"

        async def post(self, request, text: str):
            return Response({"echo": text})

Registered as ``echo.post`` (class name minus ``View``, lower-cased). ``self.request``, ``self.app``,
``self.action`` and ``self.kwargs`` (the request's params) are available inside handlers.
"""

from __future__ import annotations

import inspect
from typing import Any, ClassVar

from . import inject
from .permissions import Permission, authed, enforce
from .request import Request
from .route import Route
from .throttling import Rate, as_rate

VERBS = ("get", "post", "put", "patch", "delete")


class ViewBase:
    """What every view instance carries: the call it serves and its permission set."""

    permission_classes: ClassVar[list[Any]] = [authed]
    permission_classes_for: ClassVar[dict[str, list[Any]]] = {}
    auth: ClassVar[bool] = True
    auth_for: ClassVar[dict[str, bool]] = {}
    rate: ClassVar[Rate | str | None] = None
    rate_for: ClassVar[dict[str, Rate | str]] = {}

    app: Any
    request: Request
    ctx: inject.CallContext
    action: str
    kwargs: dict[str, Any]

    @classmethod
    def permission(cls, action: str | None = None) -> Permission:
        classes = cls.permission_classes_for.get(action or "", cls.permission_classes)
        combined: Permission | None = None
        for p in classes:
            inst = p() if isinstance(p, type) else p
            combined = inst if combined is None else combined & inst
        return combined or authed

    def bind(self, app: Any, request: Request, ctx: inject.CallContext, action: str) -> "ViewBase":
        self.app, self.request, self.ctx, self.action = app, request, ctx, action
        self.kwargs = request.data
        return self

    @classmethod
    def make_route(cls, app: Any, method: str, action: str, fn: Any, opts: dict[str, Any] | None = None) -> Route:
        """One wire method served by ``fn`` (an unbound function of this class)."""
        opts = opts or {}
        perm = opts.get("perm") or cls.permission(action)
        plan = app.plan_for(fn, skip_self=True, localns=dict(vars(cls)))

        async def run(request: Request) -> Any:
            ctx = inject.CallContext(request, app)
            view = cls().bind(app, request, ctx, action)
            if perm.static:
                await enforce(perm, request, ctx)
            kwargs = await inject.resolve(plan, ctx)
            if not perm.static:
                await enforce(perm, request, ctx)
            return await inject.invoke(plan, kwargs, view)

        rate = opts.get("rate", cls.rate_for.get(action, cls.rate))
        return Route(
            method, run, auth=opts.get("auth", cls.auth_for.get(action, cls.auth)), rate=as_rate(rate),
            idempotent=bool(opts.get("idempotent")), source=cls, doc=inspect.getdoc(fn) or "",
            schema=lambda: _route_schema(app, cls, action, plan, opts),
            meta={"perms": repr(perm), "kind": "view"},
        )


def _route_schema(app: Any, cls: type, action: str, plan: inject.Plan, opts: dict[str, Any]) -> dict[str, Any]:
    from .schema import plan_schema

    schema = plan_schema(app, plan)
    describe = getattr(cls, "describe_schema", None)  # generic views add their serializer shapes
    if describe is not None:
        describe(app, action, schema)
    return schema


class APIView(ViewBase):
    name: ClassVar[str] = ""

    def __init_subclass__(cls, **kw: Any) -> None:
        super().__init_subclass__(**kw)
        if not cls.__dict__.get("name"):
            n = cls.__name__
            for suffix in ("APIView", "View"):
                if n.endswith(suffix) and len(n) > len(suffix):
                    n = n[: -len(suffix)]
                    break
            cls.name = n.lower()

    @classmethod
    def build(cls, app: Any) -> list[Route]:
        routes: list[Route] = []
        for verb in VERBS:
            fn = inspect.getattr_static(cls, verb, None)
            if inspect.isfunction(fn):
                routes.append(cls.make_route(app, f"{cls.name}.{verb}", verb, fn))
        if not routes:
            raise TypeError(f"{cls.__name__} defines none of {VERBS}")
        return routes
