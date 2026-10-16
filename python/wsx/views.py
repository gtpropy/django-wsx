"""DRF-style ``APIView``: one class, one method per verb.

    class EchoView(APIView):
        permission_classes = [authed]
        rate = "30/min"

        async def post(self, request, text: str):
            return Response({"echo": text})

Registered as ``echo.post`` (class name minus ``View``, lower-cased).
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


class APIView:
    name: ClassVar[str] = ""
    permission_classes: ClassVar[list[Any]] = [authed]
    auth: ClassVar[bool] = True
    rate: ClassVar[Rate | str | None] = None

    def __init_subclass__(cls, **kw: Any) -> None:
        super().__init_subclass__(**kw)
        if not cls.__dict__.get("name"):
            n = cls.__name__
            cls.name = (n[:-4] if n.endswith("View") and len(n) > 4 else n).lower()

    @classmethod
    def permission(cls) -> Permission:
        perms = [p() if isinstance(p, type) else p for p in cls.permission_classes]
        combined: Permission | None = None
        for p in perms:
            combined = p if combined is None else combined & p
        return combined or authed

    @classmethod
    def build(cls, app: Any) -> list[Route]:
        perm = cls.permission()
        routes: list[Route] = []
        for verb in VERBS:
            fn = inspect.getattr_static(cls, verb, None)
            if not inspect.isfunction(fn):
                continue
            plan = app.plan_for(fn, skip_self=True, localns=dict(vars(cls)))

            async def run(request: Request, plan: inject.Plan = plan) -> Any:
                ctx = inject.CallContext(request, app)
                view = cls()
                if perm.static:
                    await enforce(perm, request, ctx)
                kwargs = await inject.resolve(plan, ctx)
                if not perm.static:
                    await enforce(perm, request, ctx)
                return await inject.invoke(plan, kwargs, view)

            routes.append(
                Route(f"{cls.name}.{verb}", run, auth=cls.auth, rate=as_rate(cls.rate), source=cls,
                      doc=inspect.getdoc(fn) or "")
            )
        if not routes:
            raise TypeError(f"{cls.__name__} defines none of {VERBS}")
        return routes
