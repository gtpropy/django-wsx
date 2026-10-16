"""`wsx run`: gateway + worker pool under a supervisor, exercised as real processes."""

import asyncio
import json
import os
import signal
import sys
from pathlib import Path

import pytest
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed

TESTS = Path(__file__).parent
ROOT = TESTS.parent


@pytest.fixture(params=["ring", "uds"])
async def stack(request):
    from conftest import rust_available

    if not rust_available():
        pytest.skip("gateway binary unavailable")
    env = dict(os.environ, PYTHONPATH=str(ROOT / "python"))
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "wsx", "run", "supervised_app:app", "--port", "0", "--workers", "2",
        "--transport", request.param, "--gateway", str(ROOT / "target" / "debug" / "wsx-gateway"),
        cwd=TESTS, env=env, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    line = (await asyncio.wait_for(proc.stdout.readline(), 20)).decode()
    assert line.startswith("wsx-gateway ready"), line
    stack = type("Stack", (), {})()
    stack.proc = proc
    stack.url = f"ws://{line.split('ws=')[1].split()[0]}/"
    yield stack
    if proc.returncode is None:
        proc.send_signal(signal.SIGTERM)
        try:
            await asyncio.wait_for(proc.wait(), 10)
        except TimeoutError:
            proc.kill()


STASH: dict[int, list] = {}  # events that arrived while waiting for a reply


async def rpc(ws, id, method, **params):
    await ws.send(json.dumps({"id": id, "method": method, "params": params}))
    while True:
        frame = json.loads(await asyncio.wait_for(ws.recv(), 5))
        if "event" in frame:
            STASH.setdefault(id_of(ws), []).append(frame)
        if frame.get("id") == id:
            return frame["result"] if "result" in frame else frame


def id_of(ws):
    return id(ws)


async def next_event(ws, name):
    for i, ev in enumerate(STASH.get(id_of(ws), [])):
        if ev["event"] == name:
            return STASH[id_of(ws)].pop(i)
    while True:
        ev = json.loads(await asyncio.wait_for(ws.recv(), 5))
        if ev.get("event") == name:
            return ev


async def open_ws(url, timeout=20):
    """Connect, retrying while workers are still starting (gateway answers 1013 until one is up)."""
    end = asyncio.get_running_loop().time() + timeout
    while True:
        try:
            ws = await connect(url)
            first = json.loads(await asyncio.wait_for(ws.recv(), 5))
            assert first["event"] == "sys.hello"
            return ws
        except (ConnectionClosed, OSError):
            if asyncio.get_running_loop().time() > end:
                raise
            await asyncio.sleep(0.2)


async def clients_on_distinct_workers(url, want=2, tries=20):
    got: dict[int, object] = {}
    extra = []
    for _ in range(tries):
        ws = await open_ws(url)
        pid = await rpc(ws, 1, "pid")
        if pid in got:
            extra.append(ws)
        else:
            got[pid] = ws
        if len(got) >= want:
            break
    for ws in extra:
        await ws.close()
    return got


async def test_pool_spreads_connections_across_workers(stack):
    sockets = [await open_ws(stack.url) for _ in range(12)]
    pids = {await rpc(ws, 1, "pid") for ws in sockets}
    assert len(pids) == 2, pids
    for ws in sockets:
        await ws.close()


async def test_events_fan_out_across_worker_processes_without_redis(stack):
    by_pid = await clients_on_distinct_workers(stack.url)
    (pid_a, a), (pid_b, b) = list(by_pid.items())[:2]
    assert pid_a != pid_b
    await rpc(a, 2, "join")
    await rpc(b, 2, "join")
    assert await rpc(a, 3, "presence") == 2  # the gateway registry counts both
    assert await rpc(a, 4, "announce", text="hello from one worker") == "sent"
    for ws in (a, b):
        ev = await next_event(ws, "news.item")
        assert ev["data"]["text"] == "hello from one worker" and ev["data"]["from_pid"] == pid_a
    await a.close()
    await b.close()


async def test_crashed_worker_is_restarted_and_its_clients_are_closed(stack):
    by_pid = await clients_on_distinct_workers(stack.url)
    victim_pid, victim_ws = next(iter(by_pid.items()))
    os.kill(victim_pid, signal.SIGKILL)
    with pytest.raises(ConnectionClosed) as e:
        await asyncio.wait_for(victim_ws.recv(), 10)
    assert e.value.rcvd.code == 1012

    # the supervisor brings a replacement up; the pool is back to two distinct live workers
    deadline = asyncio.get_running_loop().time() + 20
    while True:
        pids = {await rpc(ws, 1, "pid") for ws in [await open_ws(stack.url) for _ in range(8)]}
        if len(pids) == 2 and victim_pid not in pids:
            break
        assert asyncio.get_running_loop().time() < deadline, f"pool did not recover: {pids}"
        await asyncio.sleep(0.3)


async def test_sigterm_shuts_everything_down_without_orphans(stack):
    by_pid = await clients_on_distinct_workers(stack.url)
    ws = next(iter(by_pid.values()))
    worker_pids = list(by_pid)
    stack.proc.send_signal(signal.SIGTERM)
    with pytest.raises(ConnectionClosed) as e:
        await asyncio.wait_for(ws.recv(), 10)
    assert e.value.rcvd.code in (1001, 1012)
    assert await asyncio.wait_for(stack.proc.wait(), 15) == 0
    await asyncio.sleep(0.3)
    for pid in worker_pids:
        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)
