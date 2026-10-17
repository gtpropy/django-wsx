"""The Python client against both gateways: calls, watch, errors, reconnect + resume."""

import asyncio

import pytest
import wsx
from chat_memory import ALICE, BOB, make_app
from wsx import StaticTokenAuth


def app_with_tokens():
    app = make_app()
    app.auth_backends = [StaticTokenAuth({"ta": ALICE, "tb": BOB})]
    app.channel("news:{n}", subscribe=True)
    return app


async def test_calls_proxy_errors_and_watch(serve):
    app = app_with_tokens()
    async with serve(app) as srv:
        async with wsx.connect(srv.url, token="ta") as a, wsx.connect(srv.url, token="tb") as b:
            assert a.hello.v == 2
            room = await a.rooms.create(name="general")
            assert room.name == "general" and room.owner.name == "alice"
            await b.rooms.join(room=room.id)
            sub = await a.watch("messages", room=room.id)
            sent = await b.messages.create(room=room.id, text="hello", _key="k1")
            ev = await sub.next(3)
            assert ev.event == "messages.created" and ev.data.text == "hello" and ev.data.id == sent.id
            with pytest.raises(wsx.RemoteError) as e:
                await a.messages.update(room=room.id, pk=sent.id, text="forged")
            assert e.value.code == "forbidden"
            with pytest.raises(wsx.RemoteError) as e:
                await a.rooms.create()
            assert e.value.code == "validation_failed" and "name" in e.value.data["fields"]


async def test_bad_token_is_rejected_at_connect(serve):
    app = app_with_tokens()
    async with serve(app) as srv:
        with pytest.raises(wsx.RemoteError) as e:
            async with wsx.connect(srv.url, token="nope"):
                pass
        assert e.value.code == "unauthenticated"


async def test_client_reconnects_and_replays_missed_events(rust):
    app = app_with_tokens()
    async with rust(app) as srv:
        async with wsx.connect(srv.url, token="ta") as c:
            stream = await c.subscribe("news:1")
            await app.publish("news:1", "tick", {"i": 1})
            assert (await stream.next(3)).data.i == 1

            c._ws.transport.abort()  # the network drops
            await asyncio.sleep(0.05)
            for i in (2, 3):  # published while the client is gone
                await app.publish("news:1", "tick", {"i": i})

            got = [(await stream.next(10)).data.i for _ in range(2)]
            assert got == [2, 3]  # resumed from the last seq it had seen: nothing lost, nothing repeated
            await app.publish("news:1", "tick", {"i": 4})
            assert (await stream.next(3)).data.i == 4
            assert c.reconnects == 1


async def test_pending_calls_fail_cleanly_when_the_link_drops(rust):
    app = app_with_tokens()
    gate = asyncio.Event()

    @app.on("slow", auth=False)
    async def slow():
        await gate.wait()
        return 1

    async with rust(app) as srv:
        async with wsx.connect(srv.url, token="ta", reconnect=False) as c:
            t = asyncio.create_task(c.call("slow"))
            await asyncio.sleep(0.1)
            c._ws.transport.abort()
            with pytest.raises(ConnectionError):
                await asyncio.wait_for(t, 5)
        gate.set()
