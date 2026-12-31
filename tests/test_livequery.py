"""Live queries: snapshot + diffs, scope and permissions re-checked on every refresh, limits, cleanup."""

import asyncio

import pytest
from wsx.testing import RemoteError


def apply(state, ev):
    """What a client does with a diff: maintain pk -> item and an ordered list of pks."""
    d = ev.data
    for pk in d.removed:
        state["items"].pop(pk, None)
    for u in d.updated + d.added:
        state["items"][u.pk] = u.item
    state["order"] = list(d.order)


def view(state):
    return [state["items"][pk] for pk in state["order"]]


async def drain(client, prefix, settle=0.15):
    """Collect events until the stream goes quiet (diffs are debounced)."""
    out = []
    while True:
        try:
            out.append(await client.next_event(prefix, timeout=settle))
        except TimeoutError:
            return out


async def test_snapshot_then_added_updated_removed_and_order(world):
    app = world.make()
    async with app.test_client(user=world.alice) as a, app.test_client(user=world.bob) as b:
        old = await b.rooms.create(name="old")
        q = await a.rooms.query(limit=5)
        assert [r.name for r in q.items] == ["old"] and q.topic == f"query:{q.query}"

        new = await b.rooms.create(name="new")
        ev = await a.rooms.next_event()
        assert ev.event == "rooms.diff" and ev.topic == q.topic and ev.seq == 1
        assert [x.item.name for x in ev.data.added] == ["new"] and ev.data.removed == [] and ev.data.updated == []
        assert ev.data.order == [new.id, old.id]  # default ordering is newest first

        await b.rooms.update(pk=old.id, name="renamed")
        ev = await a.rooms.next_event()
        assert [x.item.name for x in ev.data.updated] == ["renamed"] and ev.seq == 2

        await b.rooms.delete(pk=new.id)
        ev = await a.rooms.next_event()
        assert ev.data.removed == [new.id] and ev.data.order == [old.id]


async def test_scope_is_enforced_on_every_refresh(world):
    app = world.make()
    async with app.test_client(user=world.alice) as a, app.test_client(user=world.bob) as b:
        q = await a.rooms.query()
        secret = await b.rooms.create(name="secret", private=True)
        assert not [e for e in await drain(a, "rooms")]  # alice may not see bob's private room: no diff at all
        public = await b.rooms.create(name="public")
        ev = await a.rooms.next_event()
        assert [x.item.name for x in ev.data.added] == ["public"]
        # the owner makes a visible room private: it disappears from alice's window
        await b.rooms.update(pk=public.id, private=True)
        ev = await a.rooms.next_event()
        assert ev.data.removed == [public.id]
        await b.rooms.update(pk=secret.id, private=False)
        ev = await a.rooms.next_event()
        assert [x.item.name for x in ev.data.added] == ["secret"]
        assert q.query


async def test_limit_window_pushes_the_oldest_row_out(world):
    app = world.make()
    async with app.test_client(user=world.alice) as a:
        ids = [(await a.rooms.create(name=f"r{i}")).id for i in range(2)]
        q = await a.rooms.query(limit=2)
        assert [r.name for r in q.items] == ["r1", "r0"]
        third = await a.rooms.create(name="r2")
        ev = await a.rooms.next_event()
        assert [x.item.name for x in ev.data.added] == ["r2"] and ev.data.removed == [ids[0]]
        assert ev.data.order == [third.id, ids[1]]


async def test_bursts_are_coalesced_and_the_client_converges(world):
    app = world.make()
    async with app.test_client(user=world.alice) as a, app.test_client(user=world.bob) as b:
        q = await a.rooms.query(limit=50)
        state = {"items": {}, "order": []}
        await asyncio.gather(*(b.rooms.create(name=f"burst{i}") for i in range(20)))
        events = await drain(a, "rooms", settle=0.4)
        for e in events:
            apply(state, e)
        assert 1 <= len(events) < 20  # debounced: far fewer diffs than writes
        server_view = [r.name for r in (await a.rooms.list(limit=5)).items]
        assert [r["name"] for r in view(state)][:5] == server_view  # the client's list equals the server's
        assert len(view(state)) == 5 and q.query  # the window is capped like list: Cursor(2, max=5)


async def test_unquery_stops_diffs_and_disconnect_cleans_up(world):
    app = world.make()
    async with app.test_client(user=world.alice) as a, app.test_client(user=world.bob) as b:
        q1 = await a.rooms.query()
        q2 = await a.rooms.query()
        assert q1.query != q2.query and app.live_queries.total == 2
        await a.rooms.unquery(query=q1.query)
        await b.rooms.create(name="x")
        events = await drain(a, "rooms")
        assert [e.data.query for e in events] == [q2.query]  # only the remaining query reports
    assert app.live_queries.total == 0  # connection closed: nothing leaks


async def test_limits_and_validation(world):
    app = world.make()
    app.live_queries.max_per_conn = 2
    async with app.test_client(user=world.alice) as a, app.test_client(user=world.bob) as b, app.test_client() as anon:
        await a.rooms.query()
        await a.rooms.query()
        with pytest.raises(RemoteError) as e:  # the per-connection limit is checked first: cheap, no DB work
            await a.rooms.query()
        assert e.value.code == "rate_limited"
        await b.rooms.query()  # another connection has its own budget
        for bad in ({"cursor": "x"}, {"filter": {"owner__name": "x"}}, {"order": "owner"}, {"limit": 0}, {"zzz": 1}):
            with pytest.raises(RemoteError) as e:
                await b.rooms.query(**bad)
            assert e.value.code == "validation_failed"
        with pytest.raises(RemoteError) as e:
            await anon.rooms.query()
        assert e.value.code == "unauthenticated"


async def test_losing_access_to_the_parent_closes_the_query(world):
    app = world.make()
    async with app.test_client(user=world.alice) as a, app.test_client(user=world.bob) as b:
        room = await a.rooms.create(name="shared")
        await a.rooms.join(room=room.id)
        q = await b.messages.query(room=room.id)
        assert q.items == []
        await a.messages.create(room=room.id, text="hello")
        assert [x.item.text for x in (await b.messages.next_event()).data.added] == ["hello"]
        await a.rooms.update(pk=room.id, private=True)  # bob can no longer see the room, so nor its messages
        ev = await b.next_event("messages.closed")
        assert ev.data.query == q.query and ev.data.error.code == "not_found"
        assert app.live_queries.total == 0


async def test_query_methods_appear_in_the_schema(world):
    sc = world.make().schema()
    assert {"rooms.query", "rooms.unquery"} <= set(sc["methods"])
    assert "rooms.diff" in sc["events"]
    assert "cursor" not in sc["methods"]["rooms.query"]["params"]["properties"]
