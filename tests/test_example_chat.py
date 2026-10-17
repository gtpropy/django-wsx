"""The examples/chat project end to end: real `manage.py wsx run` + `runserver`, session login through DRF,
sockets authenticated by the same cookie, and DRF writes arriving live over the WebSocket."""

import asyncio
import json
import os
import signal
import socket
import sys
from http.cookiejar import CookieJar
from pathlib import Path
from urllib.request import HTTPCookieProcessor, Request, build_opener

import pytest

pytest.importorskip("rest_framework")
from websockets.asyncio.client import connect  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
CHAT = ROOT / "examples" / "chat"


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Http:
    """A tiny cookie-keeping client for the DRF API (blocking calls run in threads)."""

    def __init__(self, base: str):
        self.base, self.jar = base, CookieJar()
        self.opener = build_opener(HTTPCookieProcessor(self.jar))
        self.opener.open(base + "/api/me/").read()  # sets the CSRF cookie

    def cookie(self, name: str) -> str:
        return next(c.value for c in self.jar if c.name == name)

    def call(self, path: str, body=None, method=None):
        data = json.dumps(body).encode() if body is not None else None
        req = Request(
            self.base + path,
            data=data,
            method=method or ("POST" if body is not None else "GET"),
            headers={
                "Content-Type": "application/json",
                "X-CSRFToken": self.cookie("csrftoken"),
                "Referer": self.base + "/",
            },
        )
        try:
            with self.opener.open(req) as r:
                raw = r.read()
                return r.status, (json.loads(raw) if raw else None)
        except Exception as e:  # urllib raises on 4xx
            if hasattr(e, "read"):
                return e.code, json.loads(e.read() or b"null")
            raise

    async def acall(self, *a, **k):
        return await asyncio.to_thread(self.call, *a, **k)

    def ws_headers(self):
        return {"Cookie": f"sessionid={self.cookie('sessionid')}"}


@pytest.fixture
async def chat(tmp_path):
    http_port, ws_port = free_port(), free_port()
    sock = f"/tmp/wsxchat{os.getpid()}.sock"
    env = dict(
        os.environ,
        PYTHONPATH=str(ROOT / "python"),
        DJANGO_SETTINGS_MODULE="config.settings",
        CHAT_DB=str(tmp_path / "chat.sqlite3"),
        CHAT_ORIGINS=f"http://localhost:{http_port}",
        WSX_GATEWAY_SOCKET=sock,
        WSX_LINK_TOKEN="chat-test-link-token-0123456789",
        WSX_PUBLIC_URL=f"ws://localhost:{ws_port}/ws/",
    )
    manage = [sys.executable, "manage.py"]
    mig = await asyncio.create_subprocess_exec(*manage, "migrate", "-v0", cwd=CHAT, env=env)
    assert await mig.wait() == 0
    gw = await asyncio.create_subprocess_exec(
        *manage,
        "wsx",
        "run",
        "--port",
        str(ws_port),
        "--workers",
        "2",
        cwd=CHAT,
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    line = (await asyncio.wait_for(gw.stdout.readline(), 30)).decode()
    assert line.startswith("wsx-gateway ready"), line
    web = await asyncio.create_subprocess_exec(
        *manage,
        "runserver",
        str(http_port),
        "--noreload",
        cwd=CHAT,
        env=env,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
    )
    base = f"http://localhost:{http_port}"
    for _ in range(100):
        try:
            await asyncio.to_thread(lambda: build_opener().open(base + "/api/me/").read())
            break
        except Exception:
            await asyncio.sleep(0.1)
    c = type("Chat", (), {})()
    c.base, c.ws_url, c.origin = base, f"ws://localhost:{ws_port}/ws/", base
    yield c
    for p in (web, gw):
        p.send_signal(signal.SIGTERM)
        try:
            await asyncio.wait_for(p.wait(), 15)
        except TimeoutError:
            p.kill()


async def rpc(ws, id, method, **params):
    await ws.send(json.dumps({"id": id, "method": method, "params": params}))
    while True:
        f = json.loads(await asyncio.wait_for(ws.recv(), 10))
        if f.get("id") == id:
            return f
        ws.stash.append(f)


async def event(ws, name):
    for i, f in enumerate(ws.stash):
        if f.get("event") == name:
            return ws.stash.pop(i)
    while True:
        f = json.loads(await asyncio.wait_for(ws.recv(), 10))
        if f.get("event") == name:
            return f
        ws.stash.append(f)


async def open_socket(chat, http):
    for _ in range(100):  # workers may still be starting
        try:
            ws = await connect(chat.ws_url, origin=chat.origin, additional_headers=http.ws_headers())
            ws.stash = []
            await asyncio.wait_for(ws.recv(), 5)  # sys.hello
            return ws
        except Exception:
            await asyncio.sleep(0.2)
    raise AssertionError("could not connect")


async def test_drf_login_session_authenticates_the_socket_and_drf_writes_arrive_live(chat):
    alice, bob = Http(chat.base), Http(chat.base)
    assert (await alice.acall("/api/register/", {"username": "alice", "password": "correct horse 42"}))[
        0
    ] == 201
    assert (await bob.acall("/api/register/", {"username": "bob", "password": "battery staple 42"}))[0] == 201
    assert (await alice.acall("/api/register/", {"username": "ALICE", "password": "correct horse 42"}))[
        0
    ] == 400
    assert (await Http(chat.base).acall("/api/rooms/"))[0] == 403  # not logged in

    a, b = await open_socket(chat, alice), await open_socket(chat, bob)

    # DRF creates a room; the live room list pushes it to both sockets with no refresh
    snap = (await rpc(b, 1, "rooms.query", order="-id", limit=20))["result"]
    assert snap["items"] == []
    status, room = await alice.acall("/api/rooms/", {"name": "lobby", "private": False})
    assert status == 201 and room["owner"] == "alice"
    diff = await event(b, "rooms.diff")
    assert [x["item"]["name"] for x in diff["data"]["added"]] == ["lobby"]

    # bob joins over the socket, alice watches; a message posted through DRF is pushed live to both
    assert (await rpc(b, 2, "rooms.join", room=room["id"]))["result"] == {"joined": room["id"]}
    for ws in (a, b):
        await rpc(ws, 3, "messages.watch", room=room["id"])
    status, posted = await alice.acall(f"/api/rooms/{room['id']}/messages/", {"text": "  hello from DRF  "})
    assert status == 201 and posted["text"] == "hello from DRF" and posted["author"] == "alice"
    for ws in (a, b):
        ev = await event(ws, "messages.created")
        assert ev["topic"] == f"room:{room['id']}" and ev["data"]["text"] == "hello from DRF"
        assert ev["data"]["author"] == {"name": "alice"}

    # and the other direction: bob posts over the socket, alice reads it back through DRF
    sent = (await rpc(b, 4, "messages.create", room=room["id"], text="hello from the socket"))["result"]
    assert sent["author"] == {"name": "bob"}
    assert (await event(a, "messages.created"))["data"]["text"] == "hello from the socket"
    status, page = await alice.acall(f"/api/rooms/{room['id']}/messages/")
    assert [m["text"] for m in page["results"]] == ["hello from the socket", "hello from DRF"]

    # the same rules on both sides: empty text is rejected by DRF and by wsx
    assert (await alice.acall(f"/api/rooms/{room['id']}/messages/", {"text": "   "}))[0] == 400
    err = (await rpc(b, 5, "messages.create", room=room["id"], text="   "))["error"]
    assert err["code"] == "validation_failed" and "text" in err["data"]["fields"]

    # private rooms: invisible to outsiders on both halves
    status, secret = await alice.acall("/api/rooms/", {"name": "secret", "private": True})
    assert (await bob.acall(f"/api/rooms/{secret['id']}/"))[0] == 404
    assert (await bob.acall(f"/api/rooms/{secret['id']}/messages/"))[0] == 404
    assert (await rpc(b, 6, "messages.list", room=secret["id"]))["error"]["code"] == "not_found"
    # posting needs membership (join first)
    pub = (await alice.acall("/api/rooms/", {"name": "open", "private": False}))[1]
    assert (await bob.acall(f"/api/rooms/{pub['id']}/messages/", {"text": "x"}))[0] == 403
    assert (await bob.acall(f"/api/rooms/{pub['id']}/join/", {}))[0] == 200
    while True:  # a membership change made through DRF re-runs the live room list: member_count goes to 2
        diff = (await event(b, "rooms.diff"))["data"]
        changed = [x["item"] for x in diff["updated"] + diff["added"] if x["pk"] == pub["id"]]
        if changed and changed[0]["member_count"] == 2:
            break
    assert (await bob.acall(f"/api/rooms/{pub['id']}/messages/", {"text": "now I can"}))[0] == 201
    # only the owner can rename or delete
    assert (await bob.acall(f"/api/rooms/{pub['id']}/", {"name": "mine"}, method="PATCH"))[0] == 403
    assert (await alice.acall(f"/api/rooms/{pub['id']}/", {"name": "renamed"}, method="PATCH"))[0] == 200

    await a.close()
    await b.close()


async def test_socket_needs_a_login_and_an_allowed_origin(chat):
    from websockets.exceptions import ConnectionClosed

    ws = await connect(chat.ws_url, origin=chat.origin)  # no session cookie
    ws.stash = []
    await asyncio.wait_for(ws.recv(), 5)
    err = (await rpc(ws, 1, "rooms.list"))["error"]
    assert err["code"] == "unauthenticated"
    await ws.close()

    alice = Http(chat.base)
    await alice.acall("/api/register/", {"username": "alice", "password": "correct horse 42"})
    with pytest.raises(Exception) as e:  # a foreign site cannot ride the cookie
        async with connect(
            chat.ws_url, origin="https://evil.example", additional_headers=alice.ws_headers()
        ) as bad:
            await asyncio.wait_for(bad.recv(), 5)
    assert "403" in str(e.value) or isinstance(e.value, ConnectionClosed)


async def test_the_websocket_url_is_declared_and_enforced(chat):
    import urllib.error

    # Django knows the URL (urls.py) and explains it when plain HTTP reaches it
    def http_get():
        try:
            build_opener().open(chat.base + "/ws/")
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read())["connect"]

    code, connect_url = await asyncio.to_thread(http_get)
    assert code == 426 and connect_url.endswith("/ws/")
    # the gateway only upgrades on that path
    with pytest.raises(Exception):  # noqa: B017
        async with connect(chat.ws_url.removesuffix("ws/"), origin=chat.origin):
            pass
