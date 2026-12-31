"""End-to-end over real sockets, run against both gateways (Python reference and Rust)."""

import asyncio
import json

import pytest
from chat_memory import ALICE, BOB, make_app
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus
from wsx import StaticTokenAuth


async def rpc(ws, id, method, **params):
    await ws.send(json.dumps({"id": id, "method": method, "params": params}))
    while True:
        frame = json.loads(await asyncio.wait_for(ws.recv(), 3))
        if frame.get("id") == id:
            return frame


async def test_full_chat_over_real_websockets(serve):
    app = make_app()
    app.auth_backends = [StaticTokenAuth({"ta": ALICE, "tb": BOB})]
    async with serve(app) as srv:
        async with connect(srv.url) as a, connect(srv.url) as b:
            hello = json.loads(await a.recv())
            assert hello["event"] == "sys.hello" and hello["data"]["v"] == 2
            await b.recv()

            assert "result" in await rpc(a, 1, "sys.auth", token="ta")
            assert "result" in await rpc(b, 1, "sys.auth", token="tb")

            room = (await rpc(a, 2, "rooms.create", name="general"))["result"]
            await rpc(b, 2, "rooms.join", room=room["id"])
            await rpc(a, 3, "messages.watch", room=room["id"])
            await rpc(b, 3, "messages.watch", room=room["id"])
            sent = await rpc(b, 4, "messages.create", room=room["id"], text="hello over tcp")
            assert sent["result"]["text"] == "hello over tcp"

            while True:  # a receives the live event
                ev = json.loads(await asyncio.wait_for(a.recv(), 3))
                if ev.get("event") == "messages.created":
                    break
            assert ev["data"]["text"] == "hello over tcp" and ev["topic"] == f"room:{room['id']}"


async def test_origin_allowlist_rejects_foreign_sites(serve):
    app = make_app(origins=["https://good.example"])
    async with serve(app) as srv:
        with pytest.raises((InvalidStatus, ConnectionClosed)):
            async with connect(srv.url, origin="https://evil.example") as ws:
                await ws.recv()
        async with connect(srv.url, origin="https://good.example") as ws:
            assert json.loads(await ws.recv())["event"] == "sys.hello"


async def test_missing_origin_policy(serve):
    app = make_app(origins=["https://good.example"], require_origin=True)
    async with serve(app) as srv:
        with pytest.raises((InvalidStatus, ConnectionClosed)):
            async with connect(srv.url) as ws:  # no Origin header at all
                await ws.recv()


async def test_auth_timeout_closes_idle_unauthenticated_sockets(serve):
    app = make_app(auth_timeout=0.2)
    async with serve(app) as srv, connect(srv.url) as ws:
        await ws.recv()  # hello
        with pytest.raises(ConnectionClosed) as e:
            await asyncio.wait_for(ws.recv(), 3)
        assert e.value.rcvd.code == 4401


async def test_binary_frames_rejected_before_auth(serve):
    app = make_app()
    async with serve(app) as srv, connect(srv.url) as ws:
        await ws.recv()
        await ws.send(b"\x00\x01")
        with pytest.raises(ConnectionClosed) as e:
            await asyncio.wait_for(ws.recv(), 3)
        assert e.value.rcvd.code == 4400


async def test_oversized_frame_closes_with_1009(serve):
    app = make_app(max_frame=200)
    async with serve(app) as srv, connect(srv.url) as ws:
        await ws.recv()
        await ws.send(json.dumps({"id": 1, "method": "x", "params": {"p": "a" * 500}}))
        with pytest.raises(ConnectionClosed) as e:
            await asyncio.wait_for(ws.recv(), 3)
        assert e.value.rcvd.code == 1009


async def test_final_auth_error_is_delivered_before_close(serve):
    app = make_app()
    async with serve(app) as srv, connect(srv.url) as ws:
        await ws.recv()
        last = None
        with pytest.raises(ConnectionClosed) as e:
            for i in range(1, 6):
                last = await rpc(ws, i, "sys.auth", token="wrong")
        assert last is not None and last["error"]["code"] == "unauthenticated"
        assert e.value.rcvd.code == 4401


async def test_oversized_result_becomes_an_error_not_a_hang(serve):
    app = make_app()

    @app.on("big", auth=False)
    async def big():
        return "x" * (2 * 1024 * 1024)

    @app.on("ok", auth=False)
    async def ok():
        return "fine"

    async with serve(app) as srv, connect(srv.url) as ws:
        await ws.recv()
        assert (await rpc(ws, 1, "big"))["error"]["code"] == "payload_too_large"
        assert (await rpc(ws, 2, "ok"))["result"] == "fine"  # the connection is still healthy


async def test_large_but_allowed_payloads_roundtrip(serve):
    app = make_app(max_frame=1024 * 1024)
    blob = "y" * 200_000

    @app.on("echo", auth=False)
    async def echo(text: str):
        return text

    async with serve(app) as srv, connect(srv.url, max_size=None) as ws:
        await ws.recv()
        for i in range(1, 6):
            await ws.send(json.dumps({"id": i, "method": "echo", "params": {"text": blob}}))
        got = [json.loads(await asyncio.wait_for(ws.recv(), 5)) for _ in range(5)]
        assert all(g["result"] == blob for g in got)


async def test_upgrades_are_only_accepted_on_the_declared_path(serve):
    app = make_app()
    app.path = "/ws/"
    async with serve(app) as srv:
        base = srv.url.rstrip("/")
        async with connect(base + "/ws/") as ok:
            assert json.loads(await ok.recv())["event"] == "sys.hello"
        for wrong in ("/", "/ws", "/ws/x", "/other/"):
            with pytest.raises((InvalidStatus, ConnectionClosed)):
                async with connect(base + wrong) as ws:
                    await asyncio.wait_for(ws.recv(), 3)


def test_path_must_look_like_a_path():
    from wsx import WSX

    for bad in ("ws", "/ws?x=1", "/ws#f"):
        with pytest.raises(ValueError):
            WSX(path=bad)
