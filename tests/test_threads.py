"""Threaded workers: several workers (thread + event loop + app + gateway link each) inside one process."""

import asyncio
import json
import os
import signal
import sys
import time
from pathlib import Path

import pytest
from websockets.asyncio.client import connect

TESTS = Path(__file__).parent
ROOT = TESTS.parent
GIL_ON = getattr(sys, "_is_gil_enabled", lambda: True)()


async def start(workers, threads, extra_env=None):
    from conftest import rust_available

    if not rust_available():
        pytest.skip("gateway binary unavailable")
    env = dict(os.environ, PYTHONPATH=f"{ROOT / 'python'}:{TESTS}", **(extra_env or {}))
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "wsx", "run", "supervised_app:create_app", "--port", "0", "--workers", str(workers),
        "--threads", str(threads), "--gateway", str(ROOT / "target" / "debug" / "wsx-gateway"),
        cwd=TESTS, env=env, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    line = (await asyncio.wait_for(proc.stdout.readline(), 20)).decode()
    assert line.startswith("wsx-gateway ready") and f"threads={threads}" in line, line
    return proc, f"ws://{line.split('ws=')[1].split()[0]}/"


async def stop(proc):
    if proc.returncode is None:
        proc.send_signal(signal.SIGTERM)
        try:
            await asyncio.wait_for(proc.wait(), 15)
        except TimeoutError:
            proc.kill()


STASH: dict[int, list] = {}


async def rpc(ws, i, method, **params):
    await ws.send(json.dumps({"id": i, "method": method, "params": params}))
    while True:
        f = json.loads(await asyncio.wait_for(ws.recv(), 20))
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


async def open_ws(url):
    for _ in range(100):
        try:
            ws = await connect(url, max_size=None)
            await asyncio.wait_for(ws.recv(), 5)
            return ws
        except Exception:
            await asyncio.sleep(0.2)
    raise AssertionError("could not connect")


async def test_one_process_hosts_several_workers_and_fan_out_crosses_them():
    proc, url = await start(workers=1, threads=3)
    try:
        sockets = [await open_ws(url) for _ in range(12)]
        ids = {tuple(await rpc(ws, 1, "tid")) for ws in sockets}
        pids = {p for p, _ in ids}
        tids = {t for _, t in ids}
        assert len(pids) == 1 and len(tids) == 3, ids  # one process, three worker threads

        by_tid = {}
        for ws in sockets:
            by_tid.setdefault(tuple(await rpc(ws, 2, "tid"))[1], ws)
        (_, a), (_, b) = list(by_tid.items())[:2]
        await rpc(a, 3, "join")
        await rpc(b, 3, "join")
        await rpc(a, 4, "announce", text="across threads")
        for ws in (a, b):
            ev = await event(ws, "news.item")
            assert ev["data"]["text"] == "across threads"
        for ws in sockets:
            await ws.close()
    finally:
        await stop(proc)


async def test_shutdown_stops_every_thread_and_leaves_no_orphans():
    proc, url = await start(workers=2, threads=2)
    ws = await open_ws(url)
    pids = set()
    for _ in range(10):
        s = await open_ws(url)
        pids.add((await rpc(s, 1, "tid"))[0])
        await s.close()
    await stop(proc)
    assert proc.returncode == 0
    await asyncio.sleep(0.3)
    for pid in pids:
        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)
    await ws.close()


@pytest.mark.skipif(GIL_ON, reason="needs a free-threaded Python (3.13t/3.14t) to run threads in parallel")
async def test_threads_give_real_parallelism_on_free_threaded_python():
    """Same 160 CPU-bound calls through 1 thread, then 4 threads, in one process each."""
    async def timed(threads):
        proc, url = await start(workers=1, threads=threads, extra_env={"PYTHON_GIL": "0"})
        try:
            clients = [await open_ws(url) for _ in range(16)]
            await asyncio.gather(*(rpc(ws, 1, "work", n=2000) for ws in clients))  # warm up
            t0 = time.perf_counter()
            async def burst(ws):  # one reader per socket: a client's calls go one after another
                for k in range(10):
                    await rpc(ws, 10 + k, "work", n=300_000)

            await asyncio.gather(*(burst(ws) for ws in clients))
            elapsed = time.perf_counter() - t0
            for ws in clients:
                await ws.close()
            return elapsed
        finally:
            await stop(proc)

    one, four = await timed(1), await timed(4)
    print(f"\n[parallelism] 1 thread {one:.2f}s, 4 threads {four:.2f}s, speedup {one / four:.2f}x (GIL off, one process)")
    assert one / four > 1.5, f"1 thread {one:.2f}s vs 4 threads {four:.2f}s: no parallel speedup"


async def test_threaded_workers_refuse_a_shared_module_level_app():
    from conftest import rust_available

    if not rust_available():
        pytest.skip("gateway binary unavailable")
    env = dict(os.environ, PYTHONPATH=f"{ROOT / 'python'}:{TESTS}", WSX_LINK_TOKEN="0123456789abcdef")
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "wsx.worker_main", "supervised_app:app", "--socket", "/tmp/nope.sock", "--threads", "2",
        cwd=TESTS, env=env, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    _out, err = await asyncio.wait_for(proc.communicate(), 20)
    assert proc.returncode == 1 and b"app *factory*" in err and b"create_app" in err
