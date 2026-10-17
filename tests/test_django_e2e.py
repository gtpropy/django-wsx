"""Django project end to end: `manage.py wsx run`-style supervisor, two worker processes, real SQLite,
JWT auth, live fan-out across workers, external publish, and out-of-band writes via signals."""

import asyncio
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest
from websockets.asyncio.client import connect
from wsx import encode_jwt
from wsx.publisher import Publisher

TESTS = Path(__file__).parent
ROOT = TESTS.parent
JWT_SECRET = "e2e-jwt-secret-e2e-jwt-secret"
ORIGIN = "https://app.example"


def run_py(code: str, env: dict) -> str:
    r = subprocess.run([sys.executable, "-c", code], env=env, cwd=TESTS, capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr
    return r.stdout.strip()


@pytest.fixture(params=[("--workers", "2"), ("--workers", "1", "--threads", "2")], ids=["2-processes", "2-threads"])
async def project(request, tmp_path):
    from conftest import rust_available

    if not rust_available():
        pytest.skip("gateway binary unavailable")
    db = str(tmp_path / "e2e.sqlite3")
    sock = f"/tmp/wsxe2e{os.getpid()}.sock"
    token = "e2e-link-token-0123456789abcdef"
    env = dict(os.environ, PYTHONPATH=f"{ROOT / 'python'}:{TESTS}", DJANGO_SETTINGS_MODULE="dj_settings",
               WSX_TEST_DB=db, WSX_LINK_TOKEN=token, WSX_GATEWAY_SOCKET=sock)
    ids = json.loads(run_py(
        "import django, json; django.setup(); from django.core.management import call_command; "
        "from django.contrib.auth import get_user_model as g; call_command('migrate', run_syncdb=True, verbosity=0); "
        "U = g(); print(json.dumps({n: U.objects.create_user(n).pk for n in ('alice','bob')}))", env))
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "django", "wsx", "run", "--port", "0", *request.param, "--socket", sock,
        "--gateway", str(ROOT / "target" / "debug" / "wsx-gateway"),
        cwd=TESTS, env=env, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    line = (await asyncio.wait_for(proc.stdout.readline(), 30)).decode()
    assert line.startswith("wsx-gateway ready"), line + (await proc.stderr.read(2000)).decode() if proc.returncode else line
    p = type("Project", (), {})()
    p.url = f"ws://{line.split('ws=')[1].split()[0]}/"
    p.ids, p.env, p.sock, p.token = ids, env, sock, token
    yield p
    proc.send_signal(signal.SIGTERM)
    try:
        await asyncio.wait_for(proc.wait(), 15)
    except TimeoutError:
        proc.kill()


def jwt(user_id):
    return encode_jwt({"user_id": user_id, "exp": time.time() + 300}, JWT_SECRET)


STASH: dict[int, list] = {}


async def rpc(ws, id, method, **params):
    await ws.send(json.dumps({"id": id, "method": method, "params": params}))
    while True:
        f = json.loads(await asyncio.wait_for(ws.recv(), 10))
        if "event" in f:
            STASH.setdefault(id_(ws), []).append(f)
        if f.get("id") == id:
            return f


def id_(ws):
    return __builtins__["id"](ws) if isinstance(__builtins__, dict) else __builtins__.id(ws)


async def event(ws, name, timeout=10):
    for i, ev in enumerate(STASH.get(id_(ws), [])):
        if ev["event"] == name:
            return STASH[id_(ws)].pop(i)
    while True:
        f = json.loads(await asyncio.wait_for(ws.recv(), timeout))
        if f.get("event") == name:
            return f


async def login(url, user_id):
    for _ in range(100):  # workers may still be starting (gateway answers 1013 until one is up)
        try:
            ws = await connect(url, origin=ORIGIN)
            await asyncio.wait_for(ws.recv(), 5)  # sys.hello
            r = await rpc(ws, 1, "sys.auth", token=jwt(user_id))
            assert r["result"] == {"authenticated": True}, r
            return ws
        except Exception:
            await asyncio.sleep(0.2)
    raise AssertionError("could not connect")


async def test_django_project_across_worker_processes(project):
    alice, bob = project.ids["alice"], project.ids["bob"]
    a, b = await login(project.url, alice), await login(project.url, bob)

    room = (await rpc(a, 2, "rooms.create", name="e2e"))["result"]
    assert room["owner"] == {"name": "alice"} and room["member_count"] == 1
    assert (await rpc(b, 2, "rooms.join", room=room["id"]))["result"] == {"joined": room["id"]}
    await rpc(a, 3, "messages.watch", room=room["id"])
    await rpc(b, 3, "messages.watch", room=room["id"])

    sent = (await rpc(b, 4, "messages.create", room=room["id"], text="persisted + fanned out"))["result"]
    assert sent["author"] == {"name": "bob"}
    ev = await event(a, "messages.created")
    await event(b, "messages.created")  # bob's own copy of the same event
    assert ev["data"]["text"] == "persisted + fanned out" and ev["topic"] == f"room:{room['id']}"

    history = (await rpc(a, 5, "messages.list", room=room["id"]))["result"]
    assert [m["text"] for m in history["items"]] == ["persisted + fanned out"]  # really in the database

    # a stranger cannot read a private room's messages
    priv = (await rpc(a, 6, "rooms.create", name="secret", private=True))["result"]
    r = await rpc(b, 6, "messages.list", room=priv["id"])
    assert r["error"]["code"] == "not_found"

    # external publish (a Django view / Celery task / cron job in another process)
    Publisher(project.sock, project.token).publish(f"room:{room['id']}", "ops.notice", {"text": "deploy in 5"})
    notice = await event(a, "ops.notice")
    assert notice["data"] == {"text": "deploy in 5"} and notice["seq"] == ev["seq"] + 1  # same topic, next seq

    # a write made outside wsx (admin, script) reaches subscribers through the signal forwarder
    run_py(
        "import django; django.setup(); import wsx.contrib.django as w; w.install_live_signals(); "
        "from django_chat.models import Message; "
        f"Message.objects.create(room_id={room['id']}, author_id={alice}, text='written by a script')",
        project.env,
    )
    out_of_band = await event(b, "messages.created")
    assert out_of_band["data"]["text"] == "written by a script" and out_of_band["data"]["author"] == {"name": "alice"}

    for ws in (a, b):
        await ws.close()


async def test_cookie_clients_from_other_origins_are_refused(project):
    from websockets.exceptions import InvalidStatus

    with pytest.raises(InvalidStatus):
        async with connect(project.url, origin="https://evil.example"):
            pass
