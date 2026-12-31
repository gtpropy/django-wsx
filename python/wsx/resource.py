"""``Resource``: one class that declares a model's whole realtime API.

    class Rooms(Resource[Room]):
        fields = ["id", "name", "owner.name"]
        write  = ["name"]
        perms  = authed & (owner | staff)
        live   = True

generates ``rooms.list/get/create/update/delete`` (+ ``watch``/``unwatch`` when
``live``) plus one method per public ``def`` in the class body. Everything is
compiled once, in ``build``; per-call work is a dict lookup and the handler.
"""

from __future__ import annotations

import inspect
import typing
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, ClassVar, Generic, TypeVar

from . import inject
from .db import Query, cursor_val
from .errors import Forbidden, Invalid, NotFound, ValidationFailed
from .listing import LIST_KEYS, Cursor, apply_to_query, finish_page, normalize_filters, parse_list_params
from .permissions import Permission, authed, enforce
from .request import Request
from .route import Route
from .serializers import Serializer, field_for_type, get_path
from .throttling import Rate, as_rate

M = TypeVar("M")

STD_ACTIONS = ("list", "get", "create", "update", "delete")


@dataclass(frozen=True, slots=True)
class Live:
    topic: str | None = None
    only: tuple[str, ...] | None = None  # subset of created/updated/deleted


def validate(*names: str) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Field validator: ``@validate("text") def clean(self, value): ...`` (raise ``Invalid``)."""

    def deco(fn: Callable[..., Any]) -> Callable[..., Any]:
        fn._wsx_validate = names  # type: ignore[attr-defined]
        return fn

    return deco


def computed(fn: Callable[..., Any]) -> Callable[..., Any]:
    """Output field from a method: ``@computed async def unread(self, obj): ...``."""
    fn._wsx_computed = True  # type: ignore[attr-defined]
    return fn


def action(**opts: Any) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Options for a custom action: ``rate``, ``auth``, ``perm``, ``name``, ``idempotent``, ``changes``.

    ``changes=False`` marks a read-only action; otherwise live queries are refreshed after it runs.
    """

    def deco(fn: Callable[..., Any]) -> Callable[..., Any]:
        fn._wsx_action = opts  # type: ignore[attr-defined]
        return fn

    return deco


class _Vars(dict):  # type: ignore[type-arg]
    """``str.format_map`` source: explicit values first, then attributes of ``obj``."""

    def __init__(self, obj: Any = None, **kw: Any) -> None:
        super().__init__(kw)
        self._obj = obj

    def __missing__(self, key: str) -> Any:
        if self._obj is None:
            raise KeyError(key)
        v = cursor_val(get_path(self._obj, key))
        if v is None:
            raise KeyError(key)
        return v


@dataclass(slots=True)
class OutField:
    parts: tuple[str, ...]
    kind: str  # attr | computed | online
    path: str
    fn: Callable[..., Any] | None = None


def _leaf(v: Any) -> Any:
    from .db import is_model_instance

    return cursor_val(v) if is_model_instance(v) else v


class Resource(Generic[M]):
    # ---- declaration ----
    model: ClassVar[type]
    name: ClassVar[str]
    parent: ClassVar[type | None] = None
    parent_key: ClassVar[str]
    parent_field: ClassVar[str]

    fields: ClassVar[list[str] | dict[str, str] | None] = None
    write: ClassVar[list[str] | None] = None
    search: ClassVar[list[str]] = []
    filters: ClassVar[dict[str, str | list[str]]] = {}
    order: ClassVar[str | list[str] | None] = None
    ordering: ClassVar[list[str] | None] = None  # fields clients may order by (default: output fields)
    page: ClassVar[Cursor] = Cursor()
    perms: ClassVar[Permission] = authed
    perms_for: ClassVar[dict[str, Permission]] = {}
    rate: ClassVar[Rate | str | None] = None
    auth: ClassVar[bool] = True
    auth_for: ClassVar[dict[str, bool]] = {}
    stamp: ClassVar[dict[str, str]] = {}
    owner_field: ClassVar[str] = "owner"
    live: ClassVar[bool | Live] = False
    presence: ClassVar[bool] = False
    channel: ClassVar[str | None] = None
    idempotent: ClassVar[tuple[str, ...] | list[str]] = ()
    annotate: ClassVar[dict[str, Any]] = {}  # computed columns (Django: aggregates/expressions)
    prefetch: ClassVar[tuple[str, ...] | list[str]] = ()
    atomic: ClassVar[bool] = True

    def __init_subclass__(cls, parent: type | None = None, **kw: Any) -> None:
        super().__init_subclass__(**kw)
        for b in getattr(cls, "__orig_bases__", ()):
            if typing.get_origin(b) is Resource:
                (arg,) = typing.get_args(b)
                if isinstance(arg, type):
                    cls.model = arg
        if parent is not None:
            cls.parent = parent
        if "name" not in cls.__dict__:
            cls.name = cls.__name__.lower()
        if cls.parent is not None:
            if "parent_key" not in cls.__dict__:
                cls.parent_key = cls.parent.model.__name__.lower()
            if "parent_field" not in cls.__dict__:
                cls.parent_field = cls.parent_key

    def __init__(self, app: Any, request: Request, ctx: inject.CallContext) -> None:
        self.app = app
        self.request = request
        self.ctx = ctx
        self.conn = request.conn
        self.user = request.conn.user
        self.parent_obj: Any = None

    # ---- overridable hooks ----
    def scope(self, user: Any) -> Any:
        """Row-level visibility. Backend-specific (callable for MemoryBackend, ``Q`` for Django)."""
        return None

    def creating(self, data: dict[str, Any]) -> Any:
        return data

    def created(self, obj: Any) -> None: ...

    def updating(self, obj: Any) -> None: ...

    def updated(self, obj: Any) -> None: ...

    def deleting(self, obj: Any) -> None: ...

    def deleted(self, obj: Any) -> None: ...

    @classmethod
    def scope_for(cls, app: Any, ctx: inject.CallContext, user: Any) -> Any:
        return cls(app, ctx.request, ctx).scope(user)

    # ---- helpers available inside actions ----
    def channel_for(self, obj: Any) -> str:
        pattern = self.channel or f"{self.model.__name__.lower()}:{{pk}}"
        return pattern.format_map(_Vars(obj, pk=cursor_val(obj)))

    async def subscribe(self, obj: Any) -> None:
        await self.conn.subscribe(self.channel_for(obj))

    async def unsubscribe(self, obj: Any) -> None:
        await self.conn.unsubscribe(self.channel_for(obj))

    async def emit(self, target: Any, event: str, **data: Any) -> None:
        """Ephemeral event (no history) to this resource's live topic, excluding the sender."""
        topic = self._comp.topic(self, None, target)
        await self.app.pubsub.publish(topic, f"{self.name}.{event}", data, log=False, exclude=self.conn)

    async def project(self, obj: Any) -> dict[str, Any]:
        return await self._comp.project(self, obj)

    @property
    def _comp(self) -> "_Compiled":
        return self.app._compiled[type(self)]

    # ---- compilation ----
    @classmethod
    def build(cls, app: Any) -> list[Route]:
        if not hasattr(cls, "model"):
            raise TypeError(f"{cls.__name__} must subclass Resource[Model]")
        if app.backend is None:
            raise RuntimeError("Resource needs a database backend: WSX(db=...)")
        comp = _Compiled(cls, app)
        app._compiled[cls] = comp
        app.resources[cls.name] = cls
        app.resources_by_model[cls.model] = cls
        return comp.routes()


class _Compiled:
    def __init__(self, cls: type[Resource[Any]], app: Any) -> None:
        self.cls, self.app, self.backend = cls, app, app.backend
        self.pk = self.backend.pk_name
        self.specs = self.backend.model_fields(cls.model)
        self.live = cls.live if isinstance(cls.live, Live) else (Live() if cls.live else None)
        self._compile_out()
        self._compile_in()
        self.filter_allow = normalize_filters(cls.filters)
        names = cls.ordering if cls.ordering is not None else [".".join(f.parts) for f in self.out]
        self.order_allow = set(names) | {self.pk}
        default = cls.order if cls.order is not None else self.pk
        self.default_order = [default] if isinstance(default, str) else list(default)
        self._hook_arity: dict[str, int] = {}

    # ---------------------------------------------------------------- output
    def _compile_out(self) -> None:
        cls = self.cls
        computed_fns = {}
        for klass in cls.__mro__:
            for n, v in vars(klass).items():
                if getattr(v, "_wsx_computed", False) and n not in computed_fns:
                    computed_fns[n] = v
        spec = cls.fields
        if spec is None:
            pairs = [(n, n) for n in self.specs]
        elif isinstance(spec, dict):
            pairs = [(src, dst) for src, dst in spec.items()]
        else:
            pairs = [(f, f) for f in spec]
        out: list[OutField] = []
        for src, dst in pairs:
            parts = tuple(dst.split(".")) if spec is None or not isinstance(spec, dict) else (dst,)
            if src in computed_fns:
                out.append(OutField(parts, "computed", src, computed_fns[src]))
            elif src == "online" and cls.presence:
                out.append(OutField(parts, "online", src))
            else:
                root = src.split(".")[0]
                if root not in self.specs and root != self.pk and root not in cls.annotate:
                    raise TypeError(f"{cls.__name__}.fields: unknown field {src!r}")
                out.append(OutField(parts, "attr", src))
        self.out = out
        rel = {f.path.rsplit(".", 1)[0].replace(".", "__") for f in out if f.kind == "attr" and "." in f.path}
        self.select = tuple(sorted(rel))

    async def project(self, res: Resource[Any], obj: Any) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for f in self.out:
            if f.kind == "attr":
                v = _leaf(get_path(obj, f.path))
            elif f.kind == "online":
                v = await self.app.pubsub.count(res.channel_for(obj))
            else:
                assert f.fn is not None
                v = f.fn(res, obj)
                if inspect.isawaitable(v):
                    v = await v
            d = result
            for part in f.parts[:-1]:
                d = d.setdefault(part, {})
            d[f.parts[-1]] = v
        return result

    # ----------------------------------------------------------------- input
    def _compile_in(self) -> None:
        cls = self.cls
        explicit = cls.__dict__.get("In")
        self.parent_field_name = getattr(cls, "parent_field", None)
        if isinstance(explicit, type) and issubclass(explicit, Serializer):
            self.In = explicit
            self.write_names = [n for n, f in explicit._declared_fields.items() if not f.read_only]
            return
        skip = set(cls.stamp) | ({self.parent_field_name} if self.parent_field_name else set())
        names = cls.write if cls.write is not None else [
            n for n, s in self.specs.items() if not s.read_only and n not in skip
        ]
        ns: dict[str, Any] = {}
        for n in names:
            spec = self.specs.get(n)
            if spec is None:
                raise TypeError(f"{cls.__name__}.write: unknown field {n!r}")
            kw: dict[str, Any] = {"required": spec.required}
            f = field_for_type(spec.tp, **kw)
            if spec.max_length is not None and hasattr(f, "max_length"):
                f.max_length = spec.max_length  # type: ignore[attr-defined]
            ns[n] = f
        for klass in cls.__mro__:
            for fn_name, fn in vars(klass).items():
                for field_name in getattr(fn, "_wsx_validate", ()):
                    if field_name not in ns:
                        raise TypeError(f"{cls.__name__}.{fn_name}: validates unknown field {field_name!r}")

                    def hook(self: Serializer, value: Any, _fn: Callable[..., Any] = fn) -> Any:
                        return _fn(self.context["resource"], value)

                    ns[f"validate_{field_name}"] = hook
        self.In = type(f"{cls.__name__}In", (Serializer,), ns)
        self.write_names = names

    # ------------------------------------------------------------ permissions
    def perm_for(self, action: str) -> Permission:
        return self.cls.perms_for.get(action, self.cls.perms)

    async def prepare(self, res: Resource[Any], action: str) -> Permission:
        perm = self.perm_for(action)
        if perm.static:
            await enforce(perm, res.request, res.ctx)
        cls = self.cls
        if cls.parent is not None:
            res.parent_obj = await self.fetch_parent(res)
            res.ctx.values[cls.parent_key] = res.parent_obj
        return perm

    async def finish_perms(self, res: Resource[Any], perm: Permission, obj: Any = None) -> None:
        if not perm.static:
            await enforce(perm, res.request, res.ctx)
        if obj is not None:
            await enforce(perm, res.request, res.ctx, obj, object_stage=True)

    async def fetch_parent(self, res: Resource[Any]) -> Any:
        cls = self.cls
        pk = res.request.data.get(cls.parent_key)
        if pk is None:
            raise ValidationFailed({cls.parent_key: ["This field is required."]})
        if isinstance(pk, bool) or not isinstance(pk, (int, str)):
            raise ValidationFailed({cls.parent_key: ["Expected an id."]})
        assert cls.parent is not None
        scope = cls.parent.scope_for(self.app, res.ctx, res.user)
        obj = await self.backend.get(cls.parent.model, pk, scope=scope)
        if obj is None:
            raise NotFound(f"{cls.parent.model.__name__} not found")
        return obj

    # --------------------------------------------------------------- queries
    def _pk_param(self, res: Resource[Any]) -> Any:
        pk = res.request.data.get("pk")
        if pk is None:
            raise ValidationFailed({"pk": ["This field is required."]})
        if isinstance(pk, bool) or not isinstance(pk, (int, str)):
            raise ValidationFailed({"pk": ["Expected an id."]})
        return pk

    async def get_obj(self, res: Resource[Any], pk: Any) -> Any:
        obj = await self.backend.get(
            self.cls.model, pk, scope=res.scope(res.user), select=self.select, annotate=self.cls.annotate or None
        )
        if obj is not None and res.parent_obj is not None:
            if self.backend.related_pk(obj, self.cls.parent_field) != cursor_val(res.parent_obj):
                obj = None
        if obj is None:
            raise NotFound(f"{self.cls.model.__name__} not found")
        return obj

    def check_keys(self, data: Mapping[str, Any], allowed: set[str]) -> None:
        extra = [k for k in data if k not in allowed]
        if extra:
            raise ValidationFailed({k: ["Unknown field."] for k in extra})

    # ---------------------------------------------------------------- hooks
    async def hook(self, res: Resource[Any], name: str, *args: Any) -> Any:
        fn = getattr(res, name)
        n = self._hook_arity.get(name)
        if n is None:
            n = self._hook_arity[name] = len(inspect.signature(fn).parameters)
        r = fn(*args[:n])
        return await r if inspect.isawaitable(r) else r

    # ---------------------------------------------------------------- live
    def topic(self, res: Resource[Any], obj: Any, target: Any = None) -> str:
        cls = self.cls
        if self.live is not None and self.live.topic:
            pattern = self.live.topic
        elif cls.parent is not None:
            pattern = cls.parent.channel or f"{cls.parent.model.__name__.lower()}:{{pk}}"
        else:
            pattern = cls.name
        kw: dict[str, Any] = {}
        if cls.parent is not None:
            parent = res.parent_obj if res.parent_obj is not None else target
            parent_pk = cursor_val(parent) if parent is not None else None
            if obj is not None and parent_pk is None:
                parent_pk = self.backend.related_pk(obj, cls.parent_field)
            if parent_pk is not None:
                kw[cls.parent_key] = parent_pk
                kw["pk"] = parent_pk
        elif obj is not None:
            kw["pk"] = cursor_val(obj)
        elif target is not None:
            kw["pk"] = cursor_val(target)
        try:
            return pattern.format_map(_Vars(obj, **kw))
        except KeyError as e:
            raise ValidationFailed({str(e.args[0]): ["This field is required."]}) from None

    async def publish(self, res: Resource[Any], event: str, obj: Any, payload: Any) -> None:
        if self.live is None:
            return
        name = f"{self.cls.name}.{event}"
        topic = self.topic(res, obj)
        wanted = not self.live.only or event in self.live.only

        async def send() -> None:
            if wanted:
                await self.app.pubsub.publish(topic, name, payload)
            # tell every worker that live queries over this resource may have changed
            await self.app.pubsub.publish(f"__lq.{self.cls.name}", "changed", {}, log=False)

        await self.backend.after_commit(send)

    # ---------------------------------------------------------------- routes
    def routes(self) -> list[Route]:
        cls = self.cls
        routes: list[Route] = []
        overridden = {n for n in STD_ACTIONS if any(n in vars(k) for k in _user_classes(cls))}
        std: dict[str, Callable[..., Any]] = {
            "list": self.std_list, "get": self.std_get, "create": self.std_create,
            "update": self.std_update, "delete": self.std_delete,
        }
        if self.live is not None:
            std["watch"] = self.std_watch
            std["unwatch"] = self.std_unwatch
            std["query"] = self.std_query
            std["unquery"] = self.std_unquery
        for name, impl in std.items():
            if name in overridden:
                continue
            routes.append(self._route(name, impl, schema=lambda n=name: self.std_schema(n)))
        routes.extend(self._custom_routes())
        return routes

    def _route(
        self,
        name: str,
        impl: Callable[..., Any],
        opts: Mapping[str, Any] | None = None,
        schema: Callable[[], dict[str, Any]] | None = None,
    ) -> Route:
        cls, app = self.cls, self.app
        opts = opts or {}

        async def run(request: Request) -> Any:
            ctx = inject.CallContext(request, app, resource=cls)
            res = cls(app, request, ctx)
            return await impl(res)

        return Route(
            f"{cls.name}.{opts.get('name', name)}",
            run,
            auth=opts.get("auth", cls.auth_for.get(name, cls.auth)),
            rate=as_rate(opts.get("rate", cls.rate)),
            idempotent=name in cls.idempotent or bool(opts.get("idempotent")),
            source=cls,
            schema=schema,
            meta={"perms": repr(opts.get("perm") or self.perm_for(name)), "kind": "resource"},
        )

    def _custom_routes(self) -> list[Route]:
        cls, app = self.cls, self.app
        out: list[Route] = []
        seen: set[str] = set()
        reserved = {"scope", "creating", "created", "updating", "updated", "deleting", "deleted"}
        for klass in _user_classes(cls):
            for n, fn in vars(klass).items():
                if n in seen or n.startswith("_") or n in reserved or not inspect.isfunction(fn):
                    continue
                if getattr(fn, "_wsx_computed", False) or getattr(fn, "_wsx_validate", None):
                    continue
                seen.add(n)
                opts = getattr(fn, "_wsx_action", {})
                plan = app.plan_for(fn, skip_self=True, localns=dict(vars(cls)))

                async def impl(res: Resource[Any], n: str = n, fn: Callable[..., Any] = fn, plan: inject.Plan = plan, opts: Mapping[str, Any] = opts) -> Any:
                    perm = opts.get("perm") or self.perm_for(n)
                    if perm.static:
                        await enforce(perm, res.request, res.ctx)
                    if cls.parent is not None:
                        res.parent_obj = await self.fetch_parent(res)
                        res.ctx.values[cls.parent_key] = res.parent_obj
                    kwargs = await inject.resolve(plan, res.ctx)
                    obj = next((v for v in kwargs.values() if isinstance(v, cls.model)), None)
                    await self.finish_perms(res, perm, obj)
                    result = await inject.invoke(plan, kwargs, res)
                    if self.live is not None and opts.get("changes", True):
                        # a custom action may change what live queries see (membership, visibility...)
                        await self.app.pubsub.publish(f"__lq.{cls.name}", "changed", {}, log=False)
                    return result


                out.append(self._route(n, impl, opts, schema=lambda plan=plan: self._custom_schema(plan)))
        return out

    # --------------------------------------------------------------- schema
    def out_schema(self) -> dict[str, Any]:
        from .schema import ANY, obj, py_type_schema

        root: dict[str, Any] = obj()
        for f in self.out:
            if f.kind == "online":
                leaf: dict[str, Any] = {"type": "integer"}
            elif f.kind == "attr" and "." not in f.path and f.path in self.specs:
                leaf = py_type_schema(self.specs[f.path].tp)
            else:
                leaf = ANY
            node = root
            for part in f.parts[:-1]:
                node = node["properties"].setdefault(part, obj())
            node["properties"][f.parts[-1]] = leaf
        return root

    def _parent_prop(self) -> dict[str, Any]:
        from .schema import ID

        cls = self.cls
        return {cls.parent_key: ID} if cls.parent is not None else {}

    def std_schema(self, name: str) -> dict[str, Any]:
        from .schema import ANY, ID, obj, serializer_schema

        cls = self.cls
        parent = self._parent_prop()
        out = self.out_schema()
        req_parent = list(parent)
        if name == "list":
            props = {
                "filter": {"type": "object", "description": "allowed: " + ", ".join(
                    f"{f}__{lk}" for f, lks in sorted(self.filter_allow.items()) for lk in sorted(lks))},
                "search": {"type": "string"},
                "order": {"anyOf": [{"type": "string"}, {"type": "array", "items": {"type": "string"}}]},
                "limit": {"type": "integer", "minimum": 1, "maximum": cls.page.max},
                "cursor": {"type": "string"},
                **parent,
            }
            return {"params": obj(props, req_parent), "result": obj({"items": {"type": "array", "items": out}, "next": {"type": ["string", "null"]}})}
        if name == "get":
            return {"params": obj({"pk": ID, **parent}, ["pk", *req_parent]), "result": out}
        if name == "create":
            w = serializer_schema(self.In, writable=True)
            return {"params": obj({**w["properties"], **parent}, [*w.get("required", []), *req_parent]), "result": out}
        if name == "update":
            w = serializer_schema(self.In, writable=True)
            return {"params": obj({"pk": ID, **w["properties"], **parent}, ["pk", *req_parent]), "result": out}
        if name == "delete":
            return {"params": obj({"pk": ID, **parent}, ["pk", *req_parent]), "result": obj({"deleted": ID})}
        if name == "query":
            lst = self.std_schema("list")
            props = {k: v for k, v in lst["params"]["properties"].items() if k != "cursor"}
            return {"params": obj(props, lst["params"].get("required", [])), "result": obj({
                "query": {"type": "string"}, "topic": {"type": "string"}, "items": {"type": "array", "items": out},
                "order": {"type": "array", "items": {"anyOf": [{"type": "integer"}, {"type": "string"}]}}})}
        if name == "unquery":
            return {"params": obj({"query": {"type": "string"}}, ["query"]), "result": obj({"query": {"type": "string"}})}
        if name in ("watch", "unwatch"):
            return {"params": obj(parent, req_parent), "result": obj({"topic": {"type": "string"}, "seq": {"type": "integer"}})}
        return {"params": obj(), "result": ANY}

    def _custom_schema(self, plan: Any) -> dict[str, Any]:
        from .schema import plan_schema

        s = plan_schema(self.app, plan)
        for k, v in self._parent_prop().items():
            s["params"]["properties"].setdefault(k, v)
            s["params"].setdefault("required", []).append(k)
        return s

    def event_schemas(self) -> dict[str, Any]:
        if self.live is None:
            return {}
        out = self.out_schema()
        topic = self.live.topic or (self.cls.name if self.cls.parent is None else "{parent}")
        names = self.live.only or ("created", "updated", "deleted")
        events = {f"{self.cls.name}.{e}": {"topic": topic, "data": out} for e in names}
        item = {"type": "object", "properties": {"pk": {"anyOf": [{"type": "integer"}, {"type": "string"}]}, "item": out}}
        pk = {"anyOf": [{"type": "integer"}, {"type": "string"}]}
        events[f"{self.cls.name}.diff"] = {"topic": "query:{query}", "data": {"type": "object", "properties": {
            "query": {"type": "string"}, "added": {"type": "array", "items": item}, "updated": {"type": "array", "items": item},
            "removed": {"type": "array", "items": pk}, "order": {"type": "array", "items": pk}}}}
        return events

    # --------------------------------------------------------- std actions
    async def list_rows(self, res: Resource[Any], *, live: bool = False) -> tuple[list[Any], Any]:
        """Authorise, validate and run a list query (shared by ``list`` and live queries)."""
        cls, data = self.cls, res.request.data
        perm = await self.prepare(res, "list")
        await self.finish_perms(res, perm)
        allowed = (set(LIST_KEYS) - ({"cursor"} if live else set())) | ({cls.parent_key} if cls.parent else set())
        self.check_keys(data, allowed)

        q = Query(
            scope=res.scope(res.user), select=self.select, prefetch=tuple(cls.prefetch), annotate=dict(cls.annotate)
        )
        if cls.parent is not None:
            q.filters.append((cls.parent_field, "exact", cursor_val(res.parent_obj)))
        p = parse_list_params(
            data,
            allow_filters=self.filter_allow,
            search_fields=cls.search,
            order_allow=self.order_allow,
            default_order=self.default_order,
            page=cls.page,
            pk_name=self.pk,
            cursors=self.app.cursors,
        )
        apply_to_query(q, p)
        return await self.backend.list(cls.model, q), p

    async def std_list(self, res: Resource[Any]) -> dict[str, Any]:
        rows, p = await self.list_rows(res)
        rows, nxt = finish_page(rows, p, self.app.cursors)
        return {"items": [await self.project(res, o) for o in rows], "next": nxt}

    async def std_query(self, res: Resource[Any]) -> dict[str, Any]:
        """Snapshot + diffs for a filtered, ordered window of this resource."""
        qid, items, order = await self.app.live_queries.add(self, res)
        return {"query": qid, "topic": f"query:{qid}", "items": items, "order": order}

    async def std_unquery(self, res: Resource[Any]) -> dict[str, Any]:
        qid = res.request.data.get("query")
        if not isinstance(qid, str):
            raise ValidationFailed({"query": ["This field is required."]})
        self.app.live_queries.remove(res.conn, qid)
        return {"query": qid}

    async def std_get(self, res: Resource[Any]) -> dict[str, Any]:
        cls = self.cls
        perm = await self.prepare(res, "get")
        self.check_keys(res.request.data, {"pk"} | ({cls.parent_key} if cls.parent else set()))
        obj = await self.get_obj(res, self._pk_param(res))
        await self.finish_perms(res, perm, obj)
        return await self.project(res, obj)

    def _validated(self, res: Resource[Any], *, partial: bool) -> dict[str, Any]:
        cls, data = self.cls, res.request.data
        allowed = set(self.write_names) | ({cls.parent_key} if cls.parent else set()) | ({"pk"} if partial else set())
        self.check_keys(data, allowed)
        ser = self.In(
            data={k: v for k, v in data.items() if k in self.write_names},
            partial=partial,
            context={"resource": res, "app": self.app, "request": res.request},
        )
        ser.is_valid(raise_exception=True)
        return dict(ser.validated_data)

    async def std_create(self, res: Resource[Any]) -> dict[str, Any]:
        cls = self.cls
        perm = await self.prepare(res, "create")
        await self.finish_perms(res, perm)
        values = self._validated(res, partial=False)
        for fld, src in cls.stamp.items():
            if src != "user":
                raise TypeError(f"{cls.__name__}.stamp: only 'user' is supported, got {src!r}")
            values[fld] = res.user
        if cls.parent is not None:
            values[cls.parent_field] = res.parent_obj
        new = await self.hook(res, "creating", values)
        values = new if new is not None else values

        async def do() -> Any:
            obj = await self.backend.create(cls.model, values)
            await self.hook(res, "created", obj)
            if cls.annotate or self.select:  # re-read so annotations and related rows are populated
                obj = await self.backend.get(
                    cls.model, cursor_val(obj), select=self.select, annotate=cls.annotate or None
                ) or obj
            await self.publish(res, "created", obj, await self.project(res, obj))
            return obj

        obj = await self._atomic(do)
        return await self.project(res, obj)

    async def std_update(self, res: Resource[Any]) -> dict[str, Any]:
        perm = await self.prepare(res, "update")
        pk = self._pk_param(res)
        values = self._validated(res, partial=True)
        if not values:
            raise ValidationFailed({"non_field_errors": ["Nothing to update."]})
        obj = await self.get_obj(res, pk)
        await self.finish_perms(res, perm, obj)

        async def do() -> Any:
            await self.hook(res, "updating", obj, values)
            await self.backend.update(obj, values)
            await self.hook(res, "updated", obj)
            await self.publish(res, "updated", obj, await self.project(res, obj))
            return obj

        return await self.project(res, await self._atomic(do))

    async def std_delete(self, res: Resource[Any]) -> dict[str, Any]:
        perm = await self.prepare(res, "delete")
        pk = self._pk_param(res)
        obj = await self.get_obj(res, pk)
        await self.finish_perms(res, perm, obj)
        snapshot = await self.project(res, obj)
        deleted_pk = cursor_val(obj)  # read before deletion: ORMs clear the pk afterwards

        async def do() -> None:
            await self.hook(res, "deleting", obj)
            await self.backend.delete(obj)
            await self.hook(res, "deleted", obj)
            await self.publish(res, "deleted", obj, snapshot)

        await self._atomic(do)
        return {"deleted": deleted_pk}

    async def _atomic(self, fn: Callable[[], Any]) -> Any:
        if not self.cls.atomic:
            return await fn()
        async with self.backend.atomic():
            return await fn()

    async def std_watch(self, res: Resource[Any]) -> dict[str, Any]:
        perm = await self.prepare(res, "watch" if "watch" in self.cls.perms_for else "list")
        await self.finish_perms(res, perm)
        topic = self.topic(res, None)
        await res.conn.subscribe(topic)
        return {"topic": topic, "seq": await self.app.pubsub.seq(topic)}

    async def std_unwatch(self, res: Resource[Any]) -> dict[str, Any]:
        await self.prepare(res, "list")
        topic = self.topic(res, None)
        await res.conn.unsubscribe(topic)
        return {"topic": topic}


def _user_classes(cls: type) -> list[type]:
    """Classes in the MRO that hold user code (everything below ``Resource``)."""
    out = []
    for k in cls.__mro__:
        if k is Resource:
            break
        out.append(k)
    return out


__all__ = ["Resource", "Cursor", "Live", "validate", "computed", "action", "Forbidden", "Invalid"]
