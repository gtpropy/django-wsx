"""A write on one worker process updates a live query held on another, through the gateway."""

import asyncio
import json
import os
import signal
import sys
from pathlib import Path

import pytest
from websockets.asyncio.client import connect

pytestmark = pytest.mark.skipif(
    not getattr(sys, "_is_gil_enabled", lambda: True)(), reason="greenlet (SQLAlchemy asyncio) segfaults on free-threaded CPython"
)

TESTS = Path(__file__).parent
ROOT = TESTS.parent


@pytest.fixture(params=["ring", "uds"])
async def stack(request, tmp_path):
    from conftest import rust_available

    if not rust_available():
        pytest.skip("gateway binary unavailable")
    import sqlalchemy as sa
    from sqla_chat import Account, Base
    from sqlalchemy.orm import Session

    db = str(tmp_path / "lq.sqlite3")
    eng = sa.create_engine(f"sqlite:///{db}")
    Base.metadata.create_all(eng)
    with Session(eng) as s:
        s.add_all([Account(username="alice"), Account(username="bob")])
        s.commit()
    eng.dispose()
    env = dict(os.environ, PYTHONPATH=f"{ROOT / 'python'}:{TESTS}", WSX_TEST_DB=db)
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "wsx", "run", "supervised_sqla_app:app", "--port", "0", "--workers", "2",
        "--transport", request.param, "--gateway", str(ROOT / "target" / "debug" / "wsx-gateway"),
        cwd=TESTS, env=env, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    line = (await asyncio.wait_for(proc.stdout.readline(), 20)).decode()
    assert line.startswith("wsx-gateway ready"), line
    st = type("S", (), {})()
    st.url = f"ws://{line.split('ws=')[1].split()[0]}/"
    yield st
    if proc.returncode is None:
        proc.send_signal(signal.SIGTERM)
        try:
            await asyncio.wait_for(proc.wait(), 10)
        except TimeoutError:
            proc.kill()


STASH: dict[int, list] = {}


async def rpc(ws, i, method, **params):
    await ws.send(json.dumps({"id": i, "method": method, "params": params}))
    while True:
        f = json.loads(await asyncio.wait_for(ws.recv(), 10))
        if "event" in f:
            STASH.setdefault(id(ws), []).append(f)
        if f.get("id") == i:
            return f["result"] if "result" in f else f


async def event(ws, name, timeout=10):
    for i, ev in enumerate(STASH.get(id(ws), [])):
        if ev["event"] == name:
            return STASH[id(ws)].pop(i)
    while True:
        f = json.loads(await asyncio.wait_for(ws.recv(), timeout))
        if f.get("event") == name:
            return f


async def login(url, token):
    for _ in range(100):
        try:
            ws = await connect(url)
            await asyncio.wait_for(ws.recv(), 5)
            r = await rpc(ws, 1, "sys.auth", token=token)
            assert r == {"authenticated": True}, r
            return ws
        except Exception:
            await asyncio.sleep(0.2)
    raise AssertionError("could not connect")


async def test_diff_crosses_worker_processes(stack):
    # alice and bob must be served by different worker processes
    pairs = []
    for _ in range(12):
        a = await login(stack.url, "1")
        b = await login(stack.url, "2")
        pa, pb = await rpc(a, 2, "pid"), await rpc(b, 2, "pid")
        if pa != pb:
            pairs.append((a, b))
            break
        await a.close()
        await b.close()
    assert pairs, "never got connections on two different workers"
    a, b = pairs[0]

    snapshot = await rpc(a, 3, "rooms.query", limit=5)
    assert snapshot["items"] == []

    made = await rpc(b, 3, "rooms.create", name="from the other worker")  # a write on worker B ...
    diff = await event(a, "rooms.diff")                                     # ... reaches alice's query on worker A
    assert [x["item"]["name"] for x in diff["data"]["added"]] == ["from the other worker"]
    assert diff["data"]["order"] == [made["id"]]

    await rpc(b, 4, "rooms.update", pk=made["id"], name="renamed elsewhere")
    diff = await event(a, "rooms.diff")
    assert [x["item"]["name"] for x in diff["data"]["updated"]] == ["renamed elsewhere"]

    await rpc(b, 5, "rooms.delete", pk=made["id"])
    diff = await event(a, "rooms.diff")
    assert diff["data"]["removed"] == [made["id"]] and diff["data"]["order"] == []
    await a.close()
    await b.close()
