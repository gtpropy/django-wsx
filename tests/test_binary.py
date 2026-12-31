"""Binary streams: uploads, downloads, flow control, limits, hostile frames. In-process first, then every gateway."""

import asyncio
import hashlib
import os

import pytest
from wsx import MB, WSX, Binary, RemoteError, Upload


def make_app(**kw):
    app = WSX(**kw)
    seen = {}

    @app.on("files.sum", auth=False)
    async def sum_(name: str, data: Upload = Upload(max=8 * MB)):
        h, n = hashlib.sha256(), 0
        async for chunk in data:
            h.update(chunk)
            n += len(chunk)
        return {"name": name, "bytes": n, "sha256": h.hexdigest()}

    @app.on("files.read", auth=False)
    async def read(data: Upload = Upload(max=1024)):
        return len(await data.read())

    @app.on("files.get", auth=False)
    async def get(n: int):
        for i in range(n):
            yield bytes([i % 256]) * 1000

    @app.on("files.blob", auth=False)
    async def blob(size: int):
        return Binary(os.urandom(size))

    @app.on("files.mixed", auth=False)
    async def mixed():
        yield {"meta": "first"}
        yield b"payload"
        yield {"meta": "last"}

    @app.on("files.slow", auth=False)
    async def slow(data: Upload = Upload(max=64 * MB)):
        n = 0
        async for chunk in data:
            n += len(chunk)
            await asyncio.sleep(0.001)
        seen["peak_window"] = data.received - data.consumed
        return n

    app.seen = seen
    return app


async def raw_conn(app):
    """A connection driven by hand: ``frames()`` yields what the server queued (hello skipped)."""
    conn = app.new_conn()
    await app.connect(conn)
    await conn.queue.get()  # sys.hello

    async def frame(timeout=2):
        return await asyncio.wait_for(conn.queue.get(), timeout)

    return conn, frame


async def test_upload_roundtrip_and_hash():
    app = make_app()
    payload = os.urandom(3 * MB + 17)
    async with app.test_client() as c:
        r = await c.upload("files.sum", payload, name="a.bin")
    assert (r.name, r.bytes, r.sha256) == ("a.bin", len(payload), hashlib.sha256(payload).hexdigest())


async def test_upload_from_async_and_plain_iterables_and_empty():
    app = make_app()
    async with app.test_client() as c:

        async def gen():
            for i in range(10):
                yield bytes([i]) * 5000

        assert (await c.upload("files.sum", gen(), name="x")).bytes == 50_000
        assert (await c.upload("files.sum", [b"a", b"b", b"c"], name="x")).bytes == 3
        assert (await c.upload("files.sum", b"", name="x")).bytes == 0


async def test_upload_limit_is_enforced_and_the_call_fails_cleanly():
    app = make_app()
    async with app.test_client() as c:
        with pytest.raises(RemoteError) as e:
            await c.upload("files.read", os.urandom(5000))
        assert e.value.code == "payload_too_large"
        assert await c.upload("files.read", b"x" * 1000) == 1000  # the connection is still fine


async def test_download_streams_binary_frames_then_done():
    app = make_app()
    async with app.test_client() as c:
        got = [chunk async for chunk in c.download("files.get", n=5)]
    assert b"".join(got) == b"".join(bytes([i]) * 1000 for i in range(5))


async def test_returning_binary_splits_into_chunks():
    app = make_app(binary_chunk=4096)
    async with app.test_client() as c:
        parts = [p async for p in c.download("files.blob", size=20_000)]
    assert [len(p) for p in parts] == [4096] * 4 + [3616]


async def test_json_and_binary_can_be_mixed_in_one_stream():
    app = make_app()
    async with app.test_client() as c:
        r = await c.call("files.mixed")
        assert [x for x in r] == [{"meta": "first"}, {"meta": "last"}]  # JSON chunks keep their own path


async def test_download_respects_the_clients_window():
    app = make_app(binary_chunk=1000, binary_stall=0.3)
    async with app.test_client() as c:
        # a client that asks for a window but never acknowledges is cut off instead of buffered forever
        q: asyncio.Queue = asyncio.Queue()
        cid = 99
        c._streams[cid] = q
        from wsx.protocol import encode

        await app.receive(
            c.conn, encode({"id": cid, "method": "files.get", "params": {"n": 50}, "window": 4000})
        )
        await asyncio.sleep(1.0)
        got = 0
        err = None
        while not q.empty():
            item = q.get_nowait()
            if isinstance(item, RemoteError):
                err = item
            elif item is not None:
                got += len(item)
        assert got == 4000 and err is not None and err.code == "stream_stalled"


async def test_upload_is_flow_controlled_by_acks():
    app = make_app(binary_window=64 * 1024)
    payload = os.urandom(2 * MB)
    async with app.test_client() as c:
        assert c.hello.binary.window == 64 * 1024
        r = await c.upload("files.slow", payload, chunk=16 * 1024)
    assert r == len(payload)


async def test_a_sender_that_ignores_the_window_is_stopped():
    app = make_app(binary_window=8 * 1024)
    conn, frame = await raw_conn(app)
    from wsx import binary
    from wsx.protocol import encode

    await app.receive(conn, encode({"id": 5, "method": "files.slow", "params": {}}))
    for _ in range(100):  # 100 x 1 KiB without ever waiting for an ack
        app.feed_binary(conn, binary.frame(5, b"x" * 1024))
    while True:
        f = await frame()
        if b'"error"' in f:
            assert b"payload_too_large" in f and b"flow-control window" in f
            break


async def test_binary_frames_for_unknown_calls_are_ignored_and_garbage_closes():
    app = make_app()
    async with app.test_client() as c:
        from wsx import binary

        app.feed_binary(c.conn, binary.frame(12345, b"orphan"))  # no such upload: dropped
        assert not c.conn.closed.is_set()
        app.feed_binary(c.conn, b"\xc1\x00")  # truncated header
        assert c.conn.closed.is_set() and c.conn.close_code == 1003


async def test_an_upload_needs_an_integer_call_id():
    app = make_app()
    conn, frame = await raw_conn(app)
    from wsx.protocol import encode

    await app.receive(conn, encode({"id": "abc", "method": "files.read", "params": {}}))
    f = await frame()
    assert b"invalid_request" in f and b"integer call id" in f


async def test_stalled_uploads_time_out():
    app = WSX()

    @app.on("t", auth=False)
    async def t(data: Upload = Upload(idle=0.2)):
        return await data.read()

    conn, frame = await raw_conn(app)
    from wsx.protocol import encode

    await app.receive(conn, encode({"id": 1, "method": "t", "params": {}}))
    assert b"stream_stalled" in await frame()


# --------------------------------------------------------------------------------- real gateways
import json  # noqa: E402
import struct  # noqa: E402

from websockets.asyncio.client import connect  # noqa: E402
from websockets.exceptions import ConnectionClosed  # noqa: E402


def bframe(cid, payload=b"", fin=False):
    return struct.pack(">BBI", 0xC1, 1 if fin else 0, cid) + payload


async def until(ws, pred, timeout=10):
    """Receive until ``pred(message)`` holds; returns that message (text decoded to JSON, binary left as bytes)."""
    while True:
        m = await asyncio.wait_for(ws.recv(), timeout)
        m = m if isinstance(m, bytes) else json.loads(m)
        if pred(m):
            return m


async def test_upload_through_every_gateway(serve):
    app = make_app(max_frame=256 * 1024)
    payload = os.urandom(1_500_000)
    async with serve(app) as srv, connect(srv.url) as ws:
        assert json.loads(await ws.recv())["data"]["binary"]["window"] == 1 << 20
        await ws.send(json.dumps({"id": 7, "method": "files.sum", "params": {"name": "big"}}))
        sent = 0
        view = memoryview(payload)
        for off in range(0, len(payload), 60_000):
            piece = bytes(view[off : off + 60_000])
            while sent + len(piece) - acked(ws) > 1 << 20:  # respect the window: wait for the server's acks
                m = await until(ws, lambda m: isinstance(m, dict) and "ack" in m or "result" in m)
                if "result" in m:
                    raise AssertionError(m)
                ws.acked = m["n"]
            await ws.send(bframe(7, piece))
            sent += len(piece)
        await ws.send(bframe(7, b"", fin=True))
        r = await until(
            ws, lambda m: isinstance(m, dict) and m.get("id") == 7 and ("result" in m or "error" in m)
        )
    assert r["result"] == {
        "name": "big",
        "bytes": len(payload),
        "sha256": hashlib.sha256(payload).hexdigest(),
    }


def acked(ws):
    return getattr(ws, "acked", 0)


async def test_download_through_every_gateway_with_and_without_a_window(serve):
    app = make_app(max_frame=256 * 1024, binary_chunk=32 * 1024)
    async with serve(app) as srv, connect(srv.url) as ws:
        await ws.recv()
        for window in (None, 64 * 1024):
            call = {"id": 3, "method": "files.blob", "params": {"size": 700_000}}
            if window:
                call["window"] = window
            await ws.send(json.dumps(call))
            got, consumed, last_ack = bytearray(), 0, 0
            while True:
                m = await until(ws, lambda m: True)
                if isinstance(m, bytes):
                    assert m[0] == 0xC1 and struct.unpack(">I", m[2:6])[0] == 3
                    got += m[6:]
                    consumed += len(m) - 6
                    if window and consumed - last_ack >= window // 4:
                        last_ack = consumed
                        await ws.send(json.dumps({"ack": 3, "n": consumed}))
                elif m.get("done"):
                    break
                else:
                    raise AssertionError(m)
            assert len(got) == 700_000


async def test_msgpack_connections_carry_binary_streams_too(serve):
    import msgspec

    app = make_app(max_frame=256 * 1024)
    async with serve(app) as srv, connect(srv.url, subprotocols=["wsx.msgpack"]) as ws:
        await ws.recv()  # hello (msgpack)
        await ws.send(msgspec.msgpack.encode({"id": 1, "method": "files.sum", "params": {"name": "m"}}))
        await ws.send(bframe(1, b"hello ", fin=False))
        await ws.send(bframe(1, b"msgpack", fin=True))
        while True:
            m = msgspec.msgpack.decode(await asyncio.wait_for(ws.recv(), 5))
            if m.get("id") == 1:
                break
        assert m["result"]["bytes"] == 13
        await ws.send(msgspec.msgpack.encode({"id": 2, "method": "files.get", "params": {"n": 2}}))
        data = b""
        while True:
            raw = await asyncio.wait_for(ws.recv(), 5)
            if raw[:1] == b"\xc1":
                data += raw[6:]
            elif msgspec.msgpack.decode(raw).get("done"):
                break
        assert len(data) == 2000


async def test_binary_frames_are_rejected_before_auth_and_when_malformed(serve):
    from wsx import StaticTokenAuth

    app = make_app()
    app.auth_backends = [StaticTokenAuth({"t": object()})]
    async with serve(app) as srv:
        async with connect(srv.url) as ws:
            await ws.recv()
            await ws.send(bframe(1, b"x"))
            with pytest.raises(ConnectionClosed) as e:
                await asyncio.wait_for(ws.recv(), 5)
            assert e.value.rcvd.code == 4400
        async with connect(srv.url) as ws:
            await ws.recv()
            await ws.send(json.dumps({"id": 1, "method": "sys.auth", "params": {"token": "t"}}))
            await until(ws, lambda m: isinstance(m, dict) and m.get("id") == 1)
            for bad in (b"\xc1\x00", b"\xc1\x02\x00\x00\x00\x01x", b"plain bytes"):
                async with connect(srv.url) as ws2:
                    await ws2.recv()
                    await ws2.send(json.dumps({"id": 1, "method": "sys.auth", "params": {"token": "t"}}))
                    await until(ws2, lambda m: isinstance(m, dict) and m.get("id") == 1)
                    await ws2.send(bad)
                    with pytest.raises(ConnectionClosed) as e:
                        await asyncio.wait_for(ws2.recv(), 5)
                    assert e.value.rcvd.code == 1003, bad


async def test_acks_are_not_rate_limited_and_orphan_frames_are_harmless(rust):
    app = make_app(conn_rate="5/sec")
    async with rust(app) as srv, connect(srv.url) as ws:
        await ws.recv()
        for _ in range(200):  # far more than the call rate; none may be dropped or answered
            await ws.send(json.dumps({"ack": 1, "n": 0}))
            await ws.send(bframe(4242, b"nobody is listening"))
        await ws.send(json.dumps({"id": 1, "method": "sys.ping"}))
        assert (await until(ws, lambda m: isinstance(m, dict) and m.get("id") == 1))["result"] == "pong"


async def test_oversized_binary_frames_close_1009(rust):
    app = make_app(max_frame=4096)
    async with rust(app) as srv, connect(srv.url) as ws:
        await ws.recv()
        await ws.send(bframe(1, b"x" * 5000))
        with pytest.raises(ConnectionClosed) as e:
            await asyncio.wait_for(ws.recv(), 5)
        assert e.value.rcvd.code == 1009


async def test_disconnect_mid_upload_leaves_no_state_behind(serve):
    app = make_app()
    async with serve(app) as srv:
        async with connect(srv.url) as ws:
            await ws.recv()
            await ws.send(json.dumps({"id": 1, "method": "files.sum", "params": {"name": "x"}}))
            await ws.send(bframe(1, b"partial"))
        await asyncio.sleep(0.3)
        async with connect(srv.url) as ws:  # the worker is still healthy
            await ws.recv()
            await ws.send(json.dumps({"id": 1, "method": "files.read", "params": {}}))
            await ws.send(bframe(1, b"abc", fin=True))
            r = await until(ws, lambda m: isinstance(m, dict) and m.get("id") == 1)
            assert r["result"] == 3


async def test_python_client_uploads_and_downloads_with_flow_control(serve, tmp_path):
    import wsx

    app = make_app(max_frame=256 * 1024)
    payload = os.urandom(5 * MB + 3)
    src = tmp_path / "in.bin"
    src.write_bytes(payload)
    async with serve(app) as srv, wsx.connect(srv.url) as c:
        want = hashlib.sha256(payload).hexdigest()
        assert (await c.upload("files.sum", payload, name="bytes")).sha256 == want
        assert (await c.upload("files.sum", src, name="path")).sha256 == want  # a path, read in a thread
        with open(src, "rb") as fh:
            assert (await c.upload("files.sum", fh, name="file")).sha256 == want

        async def gen():
            for i in range(0, len(payload), 100_000):
                yield payload[i : i + 100_000]

        assert (await c.upload("files.sum", gen(), name="gen")).sha256 == want

        got = b"".join([p async for p in c.download("files.blob", size=3 * MB, window=128 * 1024)])
        assert len(got) == 3 * MB
        out = tmp_path / "out.bin"
        assert (
            await c.download_to(out, "files.blob", size=700_000) == 700_000 and out.stat().st_size == 700_000
        )

        with pytest.raises(
            wsx.RemoteError
        ) as e:  # server-side limit surfaces as an exception, connection survives
            await c.upload("files.read", b"x" * 5000)
        assert e.value.code == "payload_too_large"
        assert await c.upload("files.read", b"x" * 10) == 10


async def test_abandoning_a_download_cancels_the_call(serve):
    import wsx

    app = WSX()
    state = {}

    @app.on("endless", auth=False)
    async def endless():
        try:
            while True:
                yield b"x" * 1000
                await asyncio.sleep(0.001)
        finally:
            state["stopped"] = True

    async with serve(app) as srv, wsx.connect(srv.url) as c:
        async for _chunk in c.download("endless", window=16 * 1024):
            break
        for _ in range(100):
            if state.get("stopped"):
                break
            await asyncio.sleep(0.05)
        assert state.get("stopped")


# --------------------------------------------------------------------------------- schema + TypeScript client
import shutil  # noqa: E402
import subprocess  # noqa: E402

NODE = shutil.which("node")

TS_SCRIPT = """
import { WsxClient } from "./client.ts";
const sha = async (b: Uint8Array) => Array.from(new Uint8Array(await crypto.subtle.digest("SHA-256", b as BufferSource)), (x) => x.toString(16).padStart(2, "0")).join("");
const c = new WsxClient(process.argv[2]);
await c.connect();
const out: any = {};
const payload = new Uint8Array(3_000_000);
for (let o = 0; o < payload.length; o += 65536) crypto.getRandomValues(payload.subarray(o, Math.min(o + 65536, payload.length)));
const r = await c.api.files.sum({ name: "ts" }, payload);                      // Uint8Array
out.uploadOk = r.bytes === payload.length && r.sha256 === (await sha(payload));
const r2 = await c.api.files.sum({ name: "blob" }, new Blob([payload]));       // Blob
out.blobOk = r2.sha256 === r.sha256;
const parts: Uint8Array[] = [];
for await (const piece of c.api.files.blob({ size: 2_000_000 }, { window: 100_000 })) parts.push(piece);
out.downloaded = parts.reduce((n, p) => n + p.length, 0);
out.chunks = parts.length;
try { await c.api.files.read({}, new Uint8Array(5000)); } catch (e: any) { out.err = e.code; }
out.after = await c.api.files.read({}, new Uint8Array(10));
let n = 0;
for await (const _ of c.api.files.blob({ size: 5_000_000 }, { window: 70_000 })) { if (++n === 2) break; }   // abandon midway
out.stillWorks = await c.api.files.read({}, new Uint8Array(3));
c.close();
console.log(JSON.stringify(out));
"""


def test_schema_marks_binary_methods():
    sc = make_app().schema()["methods"]
    assert sc["files.sum"]["binary"] == "upload" and "data" not in sc["files.sum"]["params"]["properties"]
    assert sc["files.get"].get("binary") is None  # a plain async generator: only annotated ones are known
    assert make_app().schema()["binary"]["window"] == 1 << 20


@pytest.mark.skipif(NODE is None, reason="node not installed")
async def test_typescript_client_streams_binary_in_node(rust, tmp_path):
    from wsx import codegen

    return_app = WSX(max_frame=256 * 1024)

    @return_app.on("files.sum", auth=False)
    async def sum_(name: str, data: Upload = Upload(max=8 * MB)):
        h, n = hashlib.sha256(), 0
        async for chunk in data:
            h.update(chunk)
            n += len(chunk)
        return {"name": name, "bytes": n, "sha256": h.hexdigest()}

    @return_app.on("files.read", auth=False)
    async def read(data: Upload = Upload(max=1024)) -> int:
        return len(await data.read())

    from collections.abc import AsyncIterator

    @return_app.on("files.blob", auth=False)
    async def blob(size: int) -> AsyncIterator[bytes]:
        for _ in range(size // 10_000):
            yield os.urandom(10_000)

    sc = return_app.schema()
    assert sc["methods"]["files.blob"]["binary"] == "download"
    ts = codegen.generate_ts(sc)
    assert "AsyncGenerator<Uint8Array>" in ts and "data: BinarySource" in ts
    (tmp_path / "client.ts").write_text(ts)
    (tmp_path / "run.ts").write_text(TS_SCRIPT)
    async with rust(return_app) as srv:
        r = await asyncio.to_thread(
            subprocess.run,
            [NODE, "run.ts", srv.url],
            cwd=tmp_path,
            capture_output=True,
            text=True,
            timeout=90,
        )
    assert r.returncode == 0, r.stderr[-2000:]
    out = json.loads(r.stdout.strip().splitlines()[-1])
    assert out["uploadOk"] and out["blobOk"]
    assert out["downloaded"] == 2_000_000 and out["chunks"] >= 2_000_000 // 65_530
    assert out["err"] == "payload_too_large" and out["after"] == 10 and out["stillWorks"] == 3


@pytest.mark.skipif(NODE is None or shutil.which("npx") is None, reason="node/npx not installed")
def test_generated_typescript_with_binary_passes_tsc_strict(tmp_path):
    from collections.abc import AsyncIterator

    from wsx import codegen

    app = WSX()

    @app.on("files.put", auth=False)
    async def put(name: str, data: Upload) -> int:
        return len(await data.read())

    @app.on("files.get", auth=False)
    async def get(name: str) -> AsyncIterator[bytes]:
        yield b""

    (tmp_path / "client.ts").write_text(codegen.generate_ts(app.schema()))
    (tmp_path / "use.ts").write_text(
        'import { WsxClient } from "./client.ts";\n'
        "const c = new WsxClient('ws://x');\n"
        "const n: Promise<number> = c.api.files.put({ name: 'a' }, new Uint8Array(3));\n"
        "async function f() { for await (const p of c.api.files.get({ name: 'a' }, { window: 1 })) { p.length; } }\n"
        "void n; void f;\n"
    )
    r = subprocess.run(
        [
            "npx",
            "-y",
            "-p",
            "typescript",
            "tsc",
            "--noEmit",
            "--strict",
            "--target",
            "es2022",
            "--module",
            "esnext",
            "--moduleResolution",
            "bundler",
            "--lib",
            "es2022,dom",
            "--allowImportingTsExtensions",
            "use.ts",
        ],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=180,
    )
    if "ENOTFOUND" in r.stderr or "network" in r.stderr.lower():
        pytest.skip("npm registry unreachable")
    assert r.returncode == 0, r.stdout[-1800:] + r.stderr[-500:]


async def test_upload_save_writes_the_file_without_blocking(tmp_path):
    app = WSX()
    target = tmp_path / "out.bin"

    @app.on("save", auth=False)
    async def save(data: Upload = Upload(max=4 * MB)) -> int:
        return await data.save(str(target))

    payload = os.urandom(1_000_003)
    async with app.test_client() as c:
        assert await c.upload("save", payload) == len(payload)
    assert target.read_bytes() == payload


from hypothesis import given  # noqa: E402
from hypothesis import strategies as st  # noqa: E402


@given(st.binary(max_size=300), st.binary(max_size=300))
def test_hostile_binary_frames_never_raise(head, body):
    app = make_app(max_frame=256)
    conn = app.new_conn()
    up = app.routes["files.read"].upload._bind(None, 0)
    conn.uploads[1] = up
    app.feed_binary(conn, head)  # arbitrary bytes
    app.feed_binary(
        conn, b"\xc1" + head[:1] + (1).to_bytes(4, "big") + body
    )  # well-formed header, arbitrary payload
    assert up.received <= up.max or up._error is not None
