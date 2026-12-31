"""One test per defect found in the 0.1 audit (see docs/security.md). If one fails, a hole is back."""

import asyncio
import json
import logging

import pytest
from chat_memory import ALICE, make_app
from websockets.asyncio.client import connect
from wsx import WSX, Rate, StaticTokenAuth
from wsx.link import Kind
from wsx.testing import RemoteError


async def test_1_one_malformed_frame_does_not_kill_the_consumer():
    # 0.1: must_be_str() ran outside the try block, so {"foo": 1} raised and ended the consumer.
    app = WSX()

    @app.on("ping", auth=False)
    async def ping():
        return "pong"

    async with app.test_client() as c:
        for bad in (b'{"foo":1}', b"null", b"\xff", b'{"method":null}', b'[{"method":"ping"},5]'):
            await c.send_raw(bad)
        assert await c.call("ping") == "pong"


async def test_2_anonymous_clients_have_separate_throttle_buckets():
    # 0.1: every anonymous user shared the key "anon", so one client throttled all the others.
    app = WSX()

    @app.on("p", auth=False, rate=Rate("1/min"))
    async def p():
        return 1

    async with app.test_client() as a, app.test_client() as b:
        await a.call("p")
        with pytest.raises(RemoteError):
            await a.call("p")
        assert await b.call("p") == 1


def test_3_throttle_state_is_bounded():
    # 0.1: MemoryThrottleStore only evicted on re-read, so rotating keys grew memory without bound.
    from wsx.throttling import RateLimiter

    rl = RateLimiter(max_keys=50)
    for i in range(10_000):
        rl.check(f"k{i}", Rate("1/min"), now=0.0)
    assert len(rl._buckets) <= 50


async def test_4_tokens_in_the_url_are_ignored():
    # 0.1 accepted ?token=...; URLs end up in proxy and access logs.
    app = WSX(auth=[StaticTokenAuth({"secret-token": ALICE})])
    async with app.test_client(scope={"query_string": b"token=secret-token", "headers": []}) as c:
        assert not c.conn.authenticated
    async with app.test_client(scope={"headers": [(b"authorization", b"Bearer secret-token")]}) as c:
        assert not c.conn.authenticated  # headers are not a token channel either: sys.auth only


async def test_4b_url_tokens_are_ignored_through_the_rust_gateway(rust):
    app = make_app()
    app.auth_backends = [StaticTokenAuth({"ta": ALICE})]
    async with rust(app) as srv, connect(srv.url + "?token=ta") as ws:
        await ws.recv()
        await ws.send(json.dumps({"id": 1, "method": "rooms.list"}))
        assert json.loads(await ws.recv())["error"]["code"] == "unauthenticated"


async def test_5_cross_site_websocket_hijack_needs_an_origin_allowlist():
    # 0.1 had no Origin check at all. Cookie auth refuses to start without one.
    from wsx.authentication import AuthBackend  # noqa: F401

    class CookieAuth:
        requires_origin_check = True

        async def authenticate(self, token, scope):
            return None

    with pytest.raises(ValueError, match="origins"):
        WSX(auth=[CookieAuth()])
    WSX(auth=[CookieAuth()], origins=["https://app.example"])  # fine once an allowlist exists


async def test_6_oversized_frames_and_slow_consumers_are_refused_not_buffered():
    app = make_app(max_frame=64, queue_size=2)
    async with app.test_client() as c:
        await c.send_raw(b"x" * 65)
        assert c.conn.close_code == 1009
    async with app.test_client() as c:
        c._pump_task.cancel()
        for _ in range(10):
            c.conn.enqueue(b"{}")
        assert c.conn.close_code == 1008 and c.conn.queue.qsize() <= 3


async def test_7_unexpected_errors_are_logged_with_a_trace_id(caplog):
    # 0.1: `except Exception` swallowed everything with no log at all.
    app = WSX()

    @app.on("boom", auth=False)
    async def boom():
        raise RuntimeError("kaboom")

    async with app.test_client() as c:
        with caplog.at_level(logging.ERROR, logger="wsx"), pytest.raises(RemoteError) as e:
            await c.call("boom")
    assert any("kaboom" in (r.exc_text or "") and "trace" in r.getMessage() for r in caplog.records)
    assert "kaboom" not in str(e.value)


async def test_8_rate_limit_applies_before_validation_work():
    # 0.1 validated the payload first, so attackers paid nothing for expensive junk.
    app = WSX()
    calls = []

    @app.on("expensive", auth=False, rate=Rate("1/min"))
    async def expensive(n: int):
        calls.append(n)
        return n

    async with app.test_client() as c:
        await c.call("expensive", n=1)
        with pytest.raises(RemoteError) as e:
            await c.call("expensive", n="not-an-int")  # invalid, and over the limit
        assert e.value.code == "rate_limited"  # rejected before any validation ran


async def test_9_duplicate_headers_reach_the_worker(rust_uds):
    # 0.1 did dict(headers), silently dropping all but one value of a repeated header.
    from test_rust_gateway import FakeWorker

    app = make_app()
    async with rust_uds(app, worker=False) as srv:
        w = await FakeWorker(srv.sock, srv.token).start()
        await asyncio.sleep(0.1)
        async with connect(srv.url, additional_headers=[("X-Dup", "one"), ("X-Dup", "two")]) as ws:
            await ws.recv()
            rec = await w.expect(Kind.CONNECT)
            info = json.loads(rec.payload)
            assert [v for k, v in info["headers"] if k == "x-dup"] == ["one", "two"]
        await w.stop()


def test_10_deadlines_use_monotonic_clocks():
    # 0.1 used time.time() for auth deadlines; wall-clock jumps could extend or cut them.
    import pathlib
    import re

    root = pathlib.Path(__file__).resolve().parent.parent
    for f in (root / "python" / "wsx").rglob("*.py"):
        src = f.read_text()
        for m in re.finditer(r"time\.time\(\)", src):
            line = src[: m.start()].count("\n") + 1
            # wall clock is only legitimate for JWT exp/nbf claims, which are wall-clock by definition
            assert f.name == "authentication.py", f"{f.name}:{line} uses time.time() for non-JWT logic"
    for f in (root / "crates").rglob("*.rs"):
        assert "SystemTime" not in f.read_text(), f"{f.name} uses the wall clock"
