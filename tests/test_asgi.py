"""End-to-end over a real socket: uvicorn + websockets client against the reference gateway."""

import asyncio
import json
import socket

import pytest
import uvicorn
from chat_memory import ALICE, BOB, make_app
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

from wsx import StaticTokenAuth


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Server:
    def __init__(self, app):
        self.port = free_port()
        cfg = uvicorn.Config(app.asgi, host="127.0.0.1", port=self.port, log_level="error", lifespan="on")
        self.server = uvicorn.Server(cfg)

    async def __aenter__(self):
        self.task = asyncio.create_task(self.server.serve())
        while not self.server.started:
            await asyncio.sleep(0.01)
        self.url = f"ws://127.0.0.1:{self.port}/"
        return self

    async def __aexit__(self, *exc):
        self.server.should_exit = True
        await self.task


async def rpc(ws, id, method, **params):
    await ws.send(json.dumps({"id": id, "method": method, "params": params}))
    while True:
        frame = json.loads(await asyncio.wait_for(ws.recv(), 3))
        if frame.get("id") == id:
            return frame


async def test_full_chat_over_real_websockets():
    app = make_app()
    app.auth_backends = [StaticTokenAuth({"ta": ALICE, "tb": BOB})]
    async with Server(app) as srv:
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


async def test_origin_allowlist_rejects_foreign_sites():
    app = make_app(origins=["https://good.example"])
    async with Server(app) as srv:
        with pytest.raises((InvalidStatus, ConnectionClosed)):
            async with connect(srv.url, origin="https://evil.example") as ws:
                await ws.recv()
        async with connect(srv.url, origin="https://good.example") as ws:
            assert json.loads(await ws.recv())["event"] == "sys.hello"


async def test_missing_origin_policy():
    app = make_app(origins=["https://good.example"], require_origin=True)
    async with Server(app) as srv:
        with pytest.raises((InvalidStatus, ConnectionClosed)):
            async with connect(srv.url) as ws:  # no Origin header at all
                await ws.recv()


async def test_auth_timeout_closes_idle_unauthenticated_sockets():
    app = make_app(auth_timeout=0.2)
    async with Server(app) as srv, connect(srv.url) as ws:
        await ws.recv()  # hello
        with pytest.raises(ConnectionClosed) as e:
            await asyncio.wait_for(ws.recv(), 3)
        assert e.value.rcvd.code == 4401


async def test_binary_frames_rejected_before_auth():
    app = make_app()
    async with Server(app) as srv, connect(srv.url) as ws:
        await ws.recv()
        await ws.send(b"\x00\x01")
        with pytest.raises(ConnectionClosed) as e:
            await asyncio.wait_for(ws.recv(), 3)
        assert e.value.rcvd.code == 4400


async def test_oversized_frame_closes_with_1009():
    app = make_app(max_frame=200)
    async with Server(app) as srv, connect(srv.url) as ws:
        await ws.recv()
        await ws.send(json.dumps({"id": 1, "method": "x", "params": {"p": "a" * 500}}))
        with pytest.raises(ConnectionClosed) as e:
            await asyncio.wait_for(ws.recv(), 3)
        assert e.value.rcvd.code == 1009


async def test_final_auth_error_is_delivered_before_close():
    app = make_app()
    async with Server(app) as srv, connect(srv.url) as ws:
        await ws.recv()
        last = None
        with pytest.raises(ConnectionClosed) as e:
            for i in range(1, 6):
                last = await rpc(ws, i, "sys.auth", token="wrong")
        assert last is not None and last["error"]["code"] == "unauthenticated"
        assert e.value.rcvd.code == 4401
