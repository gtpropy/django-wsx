"""Pluggable wire formats (the 0.1 shape) and the MessagePack codec, on every gateway."""

import asyncio
import json

import msgspec
import pytest
import wsx
from chat_memory import ALICE, BOB, make_app
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed
from wsx import Rate, StaticTokenAuth
from wsx.protocols import Legacy01


def legacy_app(**kw):
    app = make_app(protocol=Legacy01(), **kw)
    app.auth_backends = [StaticTokenAuth({"ta": ALICE, "tb": BOB})]
    app.channel("news:{n}", subscribe=True)
    return app


async def call(ws, i, action, **data):
    await ws.send(json.dumps({"id": i, "action": action, "data": data}))
    events = []
    while True:
        f = json.loads(await asyncio.wait_for(ws.recv(), 3))
        if f.get("id") == i:
            return f, events
        events.append(f)


async def test_legacy_protocol_end_to_end(serve):
    app = legacy_app()
    async with serve(app) as srv, connect(srv.url) as ws:
        hello = json.loads(await ws.recv())
        assert hello["action"] == "sys.hello" and hello["data"]["v"] == 2  # hello is in the legacy shape too

        f, _ = await call(ws, 1, "sys.auth", token="ta")
        assert f == {"id": 1, "ok": True, "data": {"authenticated": True}}
        f, _ = await call(ws, 2, "rooms.create", name="legacy")
        assert f["ok"] is True and f["data"]["name"] == "legacy" and "result" not in f
        f, _ = await call(ws, 3, "rooms.create")  # validation error, worker-rendered
        assert f["ok"] is False and f["error"]["code"] == "validation_failed" and "name" in f["error"]["data"]["fields"]
        f, _ = await call(ws, 4, "nope")
        assert f["ok"] is False and f["error"]["code"] == "method_not_found"

        # pushed events use the legacy shape: {"action", "room", "seq", "data"}
        await call(ws, 5, "sys.subscribe", topic="news:1")
        await app.publish("news:1", "news.item", {"n": 1})
        ev = json.loads(await asyncio.wait_for(ws.recv(), 3))
        assert ev["action"] == "news.item" and ev["room"] == "news:1" and ev["data"] == {"n": 1} and "event" not in ev


async def test_gateway_rendered_frames_use_the_apps_format(rust):
    """Ping, resume and rate-limit replies are produced by the gateway itself, from the protocol's templates."""
    app = legacy_app(conn_rate=Rate("4/min", key="conn"))
    app.channel("room:{n}", subscribe=True)
    async with rust(app) as srv, connect(srv.url) as ws:
        await ws.recv()
        f, _ = await call(ws, 1, "sys.ping")
        assert f == {"id": 1, "ok": True, "data": "pong"}  # answered by the gateway, legacy-shaped
        await call(ws, 2, "sys.auth", token="ta")
        await call(ws, 3, "sys.subscribe", topic="room:1")
        for i in range(3):
            await app.publish("room:1", "tick", {"i": i})
        for _ in range(3):
            await asyncio.wait_for(ws.recv(), 3)
        await call(ws, 4, "sys.ping")  # the 4th call still fits the budget of 4
        # the 5th is refused by the gateway itself, in the legacy error shape
        await ws.send(json.dumps({"id": 9, "action": "sys.resume", "data": {"topics": {"room:1": 1}}}))
        limited = json.loads(await asyncio.wait_for(ws.recv(), 3))
        assert limited["id"] == 9 and limited["ok"] is False and limited["error"]["code"] == "rate_limited"
        assert limited["error"]["status"] == 429


async def test_resume_works_with_the_legacy_shape(rust):
    app = legacy_app()
    async with rust(app) as srv, connect(srv.url) as ws:
        await ws.recv()
        await call(ws, 1, "sys.auth", token="ta")
        await call(ws, 2, "sys.subscribe", topic="news:1")
        for i in range(3):
            await app.publish("news:1", "tick", {"i": i})
        seqs = [json.loads(await asyncio.wait_for(ws.recv(), 3))["seq"] for _ in range(3)]
        assert seqs == [1, 2, 3]
        f, replayed = await call(ws, 3, "sys.resume", topics={"news:1": 1})
        assert f["ok"] is True and f["data"] == {"gaps": []}
        assert [e["seq"] for e in replayed] == [2, 3] and all("action" in e for e in replayed)


async def test_a_protocol_with_an_invalid_template_is_refused(rust):
    class Broken(Legacy01):
        result_template = '{"id":{id},"data":{result}'  # missing closing brace

    app = legacy_app()
    app.protocol = Broken()
    async with rust(app, worker=False) as srv:
        srv.start_worker()
        await asyncio.sleep(0.8)
        with pytest.raises(ConnectionClosed) as e:  # the gateway never accepted this worker
            async with connect(srv.url) as ws:
                await asyncio.wait_for(ws.recv(), 3)
        assert e.value.rcvd.code == 1013


# ------------------------------------------------------------------------------------------ msgpack
async def test_msgpack_codec_end_to_end(serve):
    app = make_app()
    app.auth_backends = [StaticTokenAuth({"ta": ALICE, "tb": BOB})]
    async with serve(app) as srv:
        async with wsx.connect(srv.url, token="ta", codec="msgpack") as a, wsx.connect(srv.url, token="tb") as b:
            room = await a.rooms.create(name="packed")
            assert room.name == "packed" and room.owner.name == "alice"
            await b.rooms.join(room=room.id)
            sub = await b.watch("messages", room=room.id)  # a JSON client and a msgpack client share a topic
            await a.messages.create(room=room.id, text="from msgpack")
            ev = await sub.next(3)
            assert ev.data.text == "from msgpack"
            sub_a = await a.watch("messages", room=room.id)
            await b.messages.create(room=room.id, text="from json")
            assert (await sub_a.next(3)).data.text == "from json"  # delivered to the msgpack client as binary
            with pytest.raises(wsx.RemoteError) as e:
                await a.rooms.create()
            assert e.value.code == "validation_failed"


async def test_msgpack_frames_are_binary_and_smaller_than_json(serve):
    app = make_app()
    async with serve(app) as srv:
        async with connect(srv.url, subprotocols=["wsx.msgpack"]) as ws:
            assert ws.subprotocol == "wsx.msgpack"
            hello = await ws.recv()
            assert isinstance(hello, bytes)
            decoded = msgspec.msgpack.decode(hello)
            assert decoded["event"] == "sys.hello"
            assert len(hello) < len(msgspec.json.encode(decoded))
            await ws.send(msgspec.msgpack.encode({"id": 1, "method": "sys.ping"}))
            assert msgspec.msgpack.decode(await ws.recv()) == {"id": 1, "result": "pong"}


async def test_msgpack_connections_reject_text_and_garbage(serve):
    app = make_app()
    async with serve(app) as srv:
        async with connect(srv.url, subprotocols=["wsx.msgpack"]) as ws:
            await ws.recv()
            await ws.send(json.dumps({"id": 1, "method": "sys.ping"}))  # text on a binary connection
            with pytest.raises(ConnectionClosed) as e:
                await asyncio.wait_for(ws.recv(), 3)
            assert e.value.rcvd.code == 1003
        async with connect(srv.url, subprotocols=["wsx.msgpack"]) as ws:
            await ws.recv()
            await ws.send(b"\x92\x01")  # a truncated array. (0xc1, never valid MessagePack, marks binary stream frames)
            with pytest.raises(ConnectionClosed) as e:
                await asyncio.wait_for(ws.recv(), 3)
            assert e.value.rcvd.code == 1007


async def test_json_stays_the_default_without_a_subprotocol(serve):
    app = make_app()
    async with serve(app) as srv, connect(srv.url) as ws:
        first = await ws.recv()
        assert isinstance(first, str) and json.loads(first)["event"] == "sys.hello"
