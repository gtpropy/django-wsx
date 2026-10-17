"""The same behavior must hold when tasks run eagerly (the worker enables this for speed)."""

import asyncio

import pytest
from chat_memory import ALICE, BOB, make_app
from wsx import WSX
from wsx.testing import RemoteError


async def with_eager(coro_fn):
    asyncio.get_running_loop().set_task_factory(asyncio.eager_task_factory)
    try:
        await coro_fn()
    finally:
        asyncio.get_running_loop().set_task_factory(None)


async def test_chat_flow_under_eager_tasks():
    async def scenario():
        app = make_app()
        async with app.test_client(user=ALICE) as a, app.test_client(user=BOB) as b:
            room = await a.rooms.create(name="x")
            await b.rooms.join(room=room.id)
            await a.messages.watch(room=room.id)
            m = await b.messages.create(room=room.id, text="hi", _key="k")
            assert (await b.messages.create(room=room.id, text="hi", _key="k")).id == m.id
            assert (await a.messages.next_event()).data["text"] == "hi"
            with pytest.raises(RemoteError):
                await a.messages.update(room=room.id, pk=m.id, text="forged")
            assert not a.conn.inflight  # nothing leaked: every finished call removed itself

    await with_eager(scenario)


async def test_inflight_limit_and_cancel_under_eager_tasks():
    async def scenario():
        app = WSX(inflight=2)
        gate = asyncio.Event()

        @app.on("hold", auth=False)
        async def hold():
            await gate.wait()
            return 1

        @app.on("quick", auth=False)
        async def quick():
            return 2

        async with app.test_client() as c:
            for _ in range(50):
                assert await c.call("quick") == 2
            assert not c.conn.inflight  # eager completion must not leave entries behind
            t1, t2 = asyncio.create_task(c.call("hold")), asyncio.create_task(c.call("hold"))
            await asyncio.sleep(0.02)
            assert len(c.conn.inflight) == 2
            with pytest.raises(RemoteError) as e:
                await c.call("hold")
            assert e.value.code == "rate_limited"
            gate.set()
            assert await t1 == 1 and await t2 == 1
            await asyncio.sleep(0)
            assert not c.conn.inflight

    await with_eager(scenario)
