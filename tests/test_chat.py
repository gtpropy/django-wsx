import asyncio

import pytest
from wsx.testing import RemoteError


async def test_hello_and_ping(app):
    @app.on("ping", auth=False)
    async def ping():
        return "pong"

    async with app.test_client() as c:
        await asyncio.sleep(0)
        assert await c.call("ping") == "pong"
        assert c.hello.v == 2


async def test_unauthenticated_is_rejected(app):
    async with app.test_client() as c:
        with pytest.raises(RemoteError) as e:
            await c.rooms.list()
        assert e.value.code == "unauthenticated"


async def test_sys_auth_flow(app):
    async with app.test_client() as c:
        with pytest.raises(RemoteError) as e:
            await c.call("sys.auth", token="wrong")
        assert e.value.code == "unauthenticated"
        assert (await c.call("sys.auth", token="t-alice")).authenticated
        assert (await c.rooms.list()).items == []


async def test_auth_attempt_limit_closes_connection(app):
    async with app.test_client() as c:
        for _ in range(3):
            with pytest.raises(RemoteError):
                await c.call("sys.auth", token="bad")
        assert c.conn.closed.is_set() and c.conn.close_code == 4401


async def test_room_crud_and_owner_stamp(app, alice):
    async with app.test_client(user=alice) as c:
        room = await c.rooms.create(name="general")
        assert room.name == "general" and room.owner.name == "alice" and room.private is False
        got = await c.rooms.get(pk=room.id)
        assert got.id == room.id
        upd = await c.rooms.update(pk=room.id, name="lobby")
        assert upd.name == "lobby"
        assert (await c.rooms.delete(pk=room.id)).deleted == room.id
        with pytest.raises(RemoteError) as e:
            await c.rooms.get(pk=room.id)
        assert e.value.code == "not_found"


async def test_validation_errors_are_structured(app, alice):
    async with app.test_client(user=alice) as c:
        with pytest.raises(RemoteError) as e:
            await c.rooms.create(name=123)
        assert e.value.code == "validation_failed" and e.value.status == 422
        assert "name" in e.value.data["fields"]
        with pytest.raises(RemoteError) as e:
            await c.rooms.create()
        assert e.value.data["fields"]["name"] == ["This field is required."]


async def test_unknown_and_readonly_fields_are_rejected(app, alice):
    async with app.test_client(user=alice) as c:
        with pytest.raises(RemoteError) as e:
            await c.rooms.create(name="x", owner=99, id=5)
        assert set(e.value.data["fields"]) == {"owner", "id"}


async def test_only_owner_or_staff_can_update_delete(app, alice, bob, root):
    async with app.test_client(user=alice) as a, app.test_client(user=bob) as b, app.test_client(user=root) as r:
        room = await a.rooms.create(name="mine")
        with pytest.raises(RemoteError) as e:
            await b.rooms.update(pk=room.id, name="hijack")
        assert e.value.code == "forbidden"
        with pytest.raises(RemoteError) as e:
            await b.rooms.delete(pk=room.id)
        assert e.value.code == "forbidden"
        assert (await r.rooms.update(pk=room.id, name="by-staff")).name == "by-staff"
        assert (await a.rooms.update(pk=room.id, name="by-owner")).name == "by-owner"


async def test_scope_hides_private_rooms(app, alice, bob):
    async with app.test_client(user=alice) as a, app.test_client(user=bob) as b:
        priv = await a.rooms.create(name="secret", private=True)
        await a.rooms.create(name="open")
        names = [r.name for r in (await b.rooms.list()).items]
        assert names == ["open"]
        with pytest.raises(RemoteError) as e:
            await b.rooms.get(pk=priv.id)
        assert e.value.code == "not_found"
        with pytest.raises(RemoteError) as e:
            await b.rooms.join(room=priv.id)
        assert e.value.code == "not_found"


async def test_cursor_pagination_walks_all_rows_once(app, alice):
    async with app.test_client(user=alice) as c:
        for i in range(5):
            await c.rooms.create(name=f"r{i}")
        seen, cursor = [], None
        while True:
            page = await c.rooms.list(**({"cursor": cursor} if cursor else {}))
            seen += [r.name for r in page.items]
            cursor = page.next
            if not cursor:
                break
        assert seen == ["r4", "r3", "r2", "r1", "r0"]


async def test_tampered_cursor_is_rejected(app, alice):
    async with app.test_client(user=alice) as c:
        for i in range(4):
            await c.rooms.create(name=f"r{i}")
        page = await c.rooms.list()
        with pytest.raises(RemoteError) as e:
            await c.rooms.list(cursor=page.next[:-3] + "AAA")
        assert e.value.code == "invalid_request"


async def test_filter_search_and_allowlists(app, alice):
    async with app.test_client(user=alice) as c:
        await c.rooms.create(name="alpha")
        await c.rooms.create(name="beta", private=True)
        assert [r.name for r in (await c.rooms.list(filter={"private": True})).items] == ["beta"]
        assert [r.name for r in (await c.rooms.list(search="alp")).items] == ["alpha"]
        with pytest.raises(RemoteError) as e:  # not in the filters allowlist
            await c.rooms.list(filter={"owner__name__startswith": "a"})
        assert e.value.code == "validation_failed"
        with pytest.raises(RemoteError):  # order allowlist
            await c.rooms.list(order="members")
        with pytest.raises(RemoteError):  # unknown top-level key
            await c.rooms.list(bogus=1)


async def test_messages_require_membership_and_live_fanout(app, alice, bob):
    async with app.test_client(user=alice) as a, app.test_client(user=bob) as b:
        room = await a.rooms.create(name="chat")
        with pytest.raises(RemoteError) as e:  # bob is not a member yet
            await b.messages.create(room=room.id, text="hi")
        assert e.value.code == "forbidden"

        await b.rooms.join(room=room.id)
        await a.messages.watch(room=room.id)
        await b.messages.watch(room=room.id)

        msg = await b.messages.create(room=room.id, text="  hello  ")
        assert msg.text == "hello" and msg.author.name == "bob"

        for client in (a, b):
            ev = await client.messages.next_event()
            assert ev.event == "messages.created"
            assert ev.topic == f"room:{room.id}"
            assert ev.data["text"] == "hello"


async def test_message_edit_delete_permissions_and_edited_flag(app, alice, bob, root):
    async with app.test_client(user=alice) as a, app.test_client(user=bob) as b, app.test_client(user=root) as r:
        room = await a.rooms.create(name="chat")
        await b.rooms.join(room=room.id)
        m = await b.messages.create(room=room.id, text="one")
        with pytest.raises(RemoteError) as e:
            await a.messages.update(room=room.id, pk=m.id, text="forged")
        assert e.value.code == "forbidden"
        edited = await b.messages.update(room=room.id, pk=m.id, text="two")
        assert edited.text == "two" and edited.edited is True
        await r.messages.delete(room=room.id, pk=m.id)  # staff may delete


async def test_message_validator(app, alice):
    async with app.test_client(user=alice) as a:
        room = await a.rooms.create(name="chat")
        with pytest.raises(RemoteError) as e:
            await a.messages.create(room=room.id, text="   ")
        assert "text" in e.value.data["fields"]


async def test_message_in_other_room_is_not_reachable_through_wrong_parent(app, alice):
    async with app.test_client(user=alice) as a:
        r1 = await a.rooms.create(name="one")
        r2 = await a.rooms.create(name="two")
        m = await a.messages.create(room=r1.id, text="x")
        with pytest.raises(RemoteError) as e:
            await a.messages.get(room=r2.id, pk=m.id)
        assert e.value.code == "not_found"


async def test_typing_is_ephemeral_and_not_echoed(app, alice, bob):
    async with app.test_client(user=alice) as a, app.test_client(user=bob) as b:
        room = await a.rooms.create(name="chat")
        await b.rooms.join(room=room.id)
        await a.messages.watch(room=room.id)
        await b.messages.watch(room=room.id)
        await b.messages.typing(room=room.id)
        ev = await a.messages.next_event()
        assert ev.event == "messages.typing" and ev.data["user"] == bob.pk
        assert b.no_event("messages")  # sender excluded
        assert app.pubsub.replay(f"room:{room.id}", 0) == []  # not logged


async def test_idempotent_create_dedupes_on_key(app, alice):
    async with app.test_client(user=alice) as a:
        room = await a.rooms.create(name="chat")
        m1 = await a.messages.create(room=room.id, text="once", _key="k1")
        m2 = await a.messages.create(room=room.id, text="once", _key="k1")
        assert m1.id == m2.id
        assert len((await a.messages.list(room=room.id)).items) == 1


async def test_presence_counts_subscribers(app, alice, bob):
    async with app.test_client(user=alice) as a, app.test_client(user=bob) as b:
        room = await a.rooms.create(name="chat")
        await a.rooms.join(room=room.id)
        await b.rooms.join(room=room.id)
        assert (await a.rooms.get(pk=room.id)).online == 2
        await b.rooms.leave(room=room.id)
        assert (await a.rooms.get(pk=room.id)).online == 1


async def test_malformed_frames_do_not_kill_the_connection(app):
    @app.on("ping", auth=False)
    async def ping():
        return "pong"

    async with app.test_client() as c:
        for bad in (b"not json", b"[]", b'{"id": 1}', b'{"method": 5}', b'{"method":"x","params":[1]}', b"\xff\xfe"):
            await c.send_raw(bad)
            frame = await c.next_frame()
            assert frame["id"] is None or "error" in frame
            assert "error" in frame
        assert await c.call("ping") == "pong"


async def test_frame_size_limit_closes_connection(alice, world):
    app = world.make(max_frame=100)
    async with app.test_client(user=alice) as c:
        await c.send_raw(b"x" * 101)
        assert c.conn.closed.is_set() and c.conn.close_code == 1009


async def test_per_connection_rate_limit(alice, world):
    from wsx import Rate

    app = world.make(conn_rate=Rate("3/min", key="conn"))
    async with app.test_client(user=alice) as c:
        for _ in range(3):
            await c.rooms.list()
        with pytest.raises(RemoteError) as e:
            await c.rooms.list()
        assert e.value.code == "rate_limited" and e.value.retry_after > 0


async def test_slow_consumer_is_disconnected_not_buffered(alice, world):
    app = world.make(queue_size=2)
    async with app.test_client(user=alice) as c:
        c._pump_task.cancel()  # stop draining
        for _ in range(5):
            await app.publish("t", "x", {"n": 1})
            c.conn.enqueue(b"{}")
        assert c.conn.closed.is_set() and c.conn.close_code == 1008


