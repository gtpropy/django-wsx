"""DRF-style classes: ModelSerializer, generic views, mixins, ViewSet + Router, @action. Both backends."""

import pytest
from wsx import (
    ListCreateAPIView,
    ModelSerializer,
    ModelViewSet,
    ReadOnlyModelViewSet,
    RetrieveUpdateDestroyAPIView,
    Router,
    action,
    staff,
)
from wsx.testing import RemoteError


def build(world):
    """Same DRF classes for either backend; only the model and the scope expression differ."""
    if world.kind == "memory":
        from chat_memory import Room

        def scope_for(user):
            return lambda r: (not r.private) or (r.owner and r.owner.id == user.id)
    elif world.kind == "sqlalchemy":
        from sqla_chat import Room
        from sqlalchemy import or_

        def scope_for(user):
            return or_(Room.private.is_(False), Room.owner_id == user.pk)
    else:
        from django.db.models import Q
        from django_chat.models import Room

        def scope_for(user):
            return Q(private=False) | Q(owner_id=user.pk)

    class RoomSerializer(ModelSerializer):
        class Meta:
            model = Room
            fields = ["id", "name", "private", "owner"]
            read_only_fields = ["owner"]

    class RoomViewSet(ModelViewSet):
        model = Room
        serializer_class = RoomSerializer
        filterset_fields = {"private": "exact"}
        search_fields = ["name"]
        ordering = ["-id"]
        pagination_class = __import__("wsx").Cursor(2, max=5)
        permission_classes_for = {"destroy": [staff]}

        def get_scope(self):
            return scope_for(self.request.user)

        async def perform_create(self, serializer):
            return await self.create_instance(serializer, owner=self.request.user)

        @action(detail=True)
        async def rename(self, request, name: str):
            obj = await self.get_object()
            await self.backend.update(obj, {"name": name})
            return {"renamed": name}

    class RoomReadOnly(ReadOnlyModelViewSet):
        model = Room
        serializer_class = RoomSerializer

    class RoomList(ListCreateAPIView):
        model = Room
        serializer_class = RoomSerializer
        ordering = ["id"]
        pagination_class = None

        async def perform_create(self, serializer):
            return await self.create_instance(serializer, owner=self.request.user)

    class RoomDetail(RetrieveUpdateDestroyAPIView):
        model = Room
        serializer_class = RoomSerializer

    app = world.make()
    router = Router()
    router.register("rooms_vs", RoomViewSet)
    router.register("rooms_ro", RoomReadOnly)
    app.include(router, RoomList, RoomDetail)
    return app


async def test_modelviewset_crud_through_router(world):
    app = build(world)
    async with app.test_client(user=world.alice) as c:
        r = await c.rooms_vs.create(name="alpha", owner=999)  # owner is read-only: client value is ignored
        assert r.name == "alpha" and r.owner == world.alice.pk and r.private is False
        got = await c.rooms_vs.retrieve(pk=r.id)
        assert got.id == r.id
        full = await c.rooms_vs.update(pk=r.id, name="beta", private=True)
        assert (full.name, full.private) == ("beta", True)
        part = await c.rooms_vs.partial_update(pk=r.id, name="gamma")
        assert part.name == "gamma" and part.private is True
        with pytest.raises(RemoteError) as e:  # PUT needs every required field
            await c.rooms_vs.update(pk=r.id, private=False)
        assert e.value.code == "validation_failed" and "name" in e.value.data["fields"]
        with pytest.raises(RemoteError) as e:  # destroy is staff-only
            await c.rooms_vs.destroy(pk=r.id)
        assert e.value.code == "forbidden"


async def test_staff_can_destroy_and_custom_detail_action(world):
    app = build(world)
    async with app.test_client(user=world.alice) as a, app.test_client(user=world.root) as r:
        room = await a.rooms_vs.create(name="x")
        assert (await a.rooms_vs.rename(pk=room.id, name="renamed")) == {"renamed": "renamed"}
        assert (await a.rooms_vs.retrieve(pk=room.id)).name == "renamed"
        with pytest.raises(RemoteError) as e:
            await a.rooms_vs.rename(name="no pk")  # detail action without a lookup value
        assert e.value.code == "validation_failed"
        assert (await r.rooms_vs.destroy(pk=room.id)).deleted == room.id
        with pytest.raises(RemoteError) as e:
            await a.rooms_vs.retrieve(pk=room.id)
        assert e.value.code == "not_found"


async def test_pagination_filter_search_and_allowlists(world):
    app = build(world)
    async with app.test_client(user=world.alice) as c:
        for i in range(5):
            await c.rooms_vs.create(name=f"room{i}", private=(i % 2 == 1))
        seen, cursor = [], None
        while True:
            page = await c.rooms_vs.list(**({"cursor": cursor} if cursor else {}))
            seen += [r.name for r in page.items]
            cursor = page.next
            if not cursor:
                break
        assert seen == ["room4", "room3", "room2", "room1", "room0"]
        assert [r.name for r in (await c.rooms_vs.list(filter={"private": True})).items] == ["room3", "room1"]
        assert [r.name for r in (await c.rooms_vs.list(search="room2")).items] == ["room2"]
        for bad in ({"filter": {"owner__name": "x"}}, {"order": "owner"}, {"bogus": 1}, {"limit": 0}):
            with pytest.raises(RemoteError) as e:
                await c.rooms_vs.list(**bad)
            assert e.value.code == "validation_failed"


async def test_scope_hides_rows_from_other_users(world):
    app = build(world)
    async with app.test_client(user=world.alice) as a, app.test_client(user=world.bob) as b:
        secret = await a.rooms_vs.create(name="secret", private=True)
        await a.rooms_vs.create(name="open")
        assert [r.name for r in (await b.rooms_vs.list()).items] == ["open"]
        with pytest.raises(RemoteError) as e:
            await b.rooms_vs.retrieve(pk=secret.id)
        assert e.value.code == "not_found"


async def test_readonly_viewset_exposes_only_reads(world):
    app = build(world)
    methods = {m for m in app.routes if m.startswith("rooms_ro.")}
    assert methods == {"rooms_ro.list", "rooms_ro.retrieve"}


async def test_generic_api_views_map_verbs_to_actions(world):
    app = build(world)
    assert {"roomlist.get", "roomlist.post", "roomdetail.get", "roomdetail.put", "roomdetail.patch",
            "roomdetail.delete"} <= set(app.routes)
    async with app.test_client(user=world.alice) as c:
        made = await c.roomlist.post(name="via-generic")
        assert made.owner == world.alice.pk
        assert [r.name for r in await c.roomlist.get()] == ["via-generic"]  # unpaginated: a plain list
        assert (await c.roomdetail.patch(pk=made.id, name="patched")).name == "patched"
        assert (await c.roomdetail.get(pk=made.id)).name == "patched"
        assert (await c.roomdetail.delete(pk=made.id)).deleted == made.id


async def test_schema_describes_drf_methods(world):
    app = build(world)
    sc = app.schema()
    create = sc["methods"]["rooms_vs.create"]
    assert "name" in create["params"]["properties"] and "owner" not in create["params"]["properties"]
    assert create["params"]["required"] == ["name"]
    assert sc["methods"]["rooms_vs.list"]["result"]["properties"]["items"]["type"] == "array"
    assert "rooms_vs.rename" in sc["methods"]
