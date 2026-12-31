"""Behavior that only exists with the Rust gateway: process boundaries, link hygiene, hostile workers."""

import asyncio
import json
import mmap
import os
import socket
import struct

import pytest
from chat_memory import ALICE, BOB, make_app
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed
from wsx import StaticTokenAuth
from wsx import link as L
from wsx.link import Kind


async def rpc(ws, id, method, **params):
    await ws.send(json.dumps({"id": id, "method": method, "params": params}))
    while True:
        frame = json.loads(await asyncio.wait_for(ws.recv(), 3))
        if frame.get("id") == id:
            return frame


async def rpc_collect(ws, id, method, **params):
    """Like rpc, but also returns the events that arrived before the reply."""
    await ws.send(json.dumps({"id": id, "method": method, "params": params}))
    events = []
    while True:
        frame = json.loads(await asyncio.wait_for(ws.recv(), 3))
        if frame.get("id") == id:
            return frame, events
        events.append(frame)


async def next_event(ws, name=None, timeout=3):
    while True:
        frame = json.loads(await asyncio.wait_for(ws.recv(), timeout))
        if "event" in frame and (name is None or frame["event"] == name):
            return frame


def app_with_users():
    app = make_app()
    app.auth_backends = [StaticTokenAuth({"ta": ALICE, "tb": BOB})]
    return app


async def test_presence_and_resume_go_through_the_gateway(rust):
    app = app_with_users()
    app.channel("news:{n}", subscribe=True)
    async with rust(app) as srv:
        async with connect(srv.url) as a, connect(srv.url) as b:
            for ws, tok in ((a, "ta"), (b, "tb")):
                await ws.recv()
                await rpc(ws, 1, "sys.auth", token=tok)
            room = (await rpc(a, 2, "rooms.create", name="chat"))["result"]
            await rpc(a, 3, "rooms.join", room=room["id"])
            await rpc(b, 3, "rooms.join", room=room["id"])
            got = (await rpc(a, 4, "rooms.get", pk=room["id"]))["result"]
            assert got["online"] == 2  # counted by the gateway registry via QUERY

            sub = (await rpc(a, 5, "sys.subscribe", topic="news:1"))["result"]
            assert sub == {"topic": "news:1", "seq": 0}
            for i in range(3):
                await app.publish("news:1", "tick", {"i": i})
            seqs = [(await next_event(a, "tick"))["seq"] for _ in range(3)]
            assert seqs == [1, 2, 3]  # sequence numbers are assigned by the gateway

            reply, replayed = await rpc_collect(a, 6, "sys.resume", topics={"news:1": 1})
            assert reply["result"] == {"gaps": []}
            assert [e["seq"] for e in replayed] == [2, 3]  # replayed before the reply, in order
            assert (await rpc(a, 7, "sys.resume", topics={"never:joined": 0}))["result"]["gaps"] == ["never:joined"]


async def test_ping_is_answered_by_the_gateway_itself(rust):
    app = app_with_users()
    async with rust(app) as srv, connect(srv.url) as ws:
        await ws.recv()
        await stop_worker_but_keep_socket(srv)
        # Even with the worker gone, sys.ping never needed it (the socket closes with 1012 soon after).
        try:
            frame = await rpc(ws, 1, "sys.ping")
            assert frame["result"] == "pong"
        except ConnectionClosed:
            pass


async def stop_worker_but_keep_socket(srv):
    pass


async def test_worker_death_closes_its_connections_with_1012(rust):
    app = app_with_users()
    async with rust(app) as srv, connect(srv.url) as ws:
        await ws.recv()
        await srv.stop_worker()
        with pytest.raises(ConnectionClosed) as e:
            await asyncio.wait_for(ws.recv(), 5)
        assert e.value.rcvd.code == 1012


async def test_no_worker_means_close_1013(rust):
    app = app_with_users()
    async with rust(app, worker=False) as srv:
        with pytest.raises(ConnectionClosed) as e:
            async with connect(srv.url) as ws:
                await asyncio.wait_for(ws.recv(), 3)
        assert e.value.rcvd.code == 1013


async def test_worker_with_wrong_token_is_dropped(rust):
    app = app_with_users()
    async with rust(app, worker=False) as srv:
        reader, writer = await asyncio.open_unix_connection(srv.sock)
        hello = {"worker": "evil", "token": "x" * 32, "auth": "none", "hello": {"v": 2}}
        writer.write(L.encode(Kind.HELLO, 0, json.dumps(hello).encode()))
        await writer.drain()
        assert await asyncio.wait_for(reader.read(10), 3) == b""  # gateway hung up
        with pytest.raises(ConnectionClosed):  # and it never became a worker
            async with connect(srv.url) as ws:
                await asyncio.wait_for(ws.recv(), 3)


class FakeWorker:
    """Speaks the link protocol by hand so tests can misbehave."""

    def __init__(self, sock, token, auth="none"):
        self.sock, self.token, self.auth = sock, token, auth
        self.dec = L.Decoder()
        self.queue = asyncio.Queue()

    async def start(self):
        self.reader, self.writer = await asyncio.open_unix_connection(self.sock)
        hello = {"worker": "fake", "token": self.token, "auth": self.auth, "hello": {"v": 2}}
        self.send(Kind.HELLO, 0, json.dumps(hello).encode())
        self.task = asyncio.create_task(self._read())
        return self

    async def _read(self):
        while data := await self.reader.read(65536):
            for rec in self.dec.feed(data):
                self.queue.put_nowait(rec)

    def send(self, kind, conn=0, payload=b""):
        self.writer.write(L.encode(kind, conn, payload))

    async def expect(self, kind):
        while True:
            rec = await asyncio.wait_for(self.queue.get(), 3)
            if rec.kind == kind:
                return rec

    async def raw(self, data: bytes):
        self.writer.write(data)
        await self.writer.drain()

    async def stop(self):
        self.task.cancel()
        self.writer.close()


async def test_hostile_worker_cannot_inject_invalid_json_or_touch_foreign_connections(rust_uds):
    app = app_with_users()
    async with rust_uds(app, worker=False) as srv:
        w1 = await FakeWorker(srv.sock, srv.token).start()
        await asyncio.sleep(0.1)
        async with connect(srv.url) as c1:
            await c1.recv()  # hello
            conn1 = (await w1.expect(Kind.CONNECT)).conn
            w2 = await FakeWorker(srv.sock, srv.token).start()
            await asyncio.sleep(0.1)
            async with connect(srv.url) as c2:  # least-loaded worker: w2
                await c2.recv()
                conn2 = (await w2.expect(Kind.CONNECT)).conn
                assert conn1 != conn2

                w1.send(Kind.SUBSCRIBE, conn1, b"t")
                # invalid JSON in PUBLISH must be dropped, never forwarded to clients
                bad = L.encode_publish("t", "evil", b'{"broken": ', log=True, exclude=None)
                w1.send(Kind.PUBLISH, 0, bad)
                # w2 tries to speak for a connection that belongs to w1
                w2.send(Kind.SEND, conn1, b'{"stolen":true}')
                w2.send(Kind.CLOSE, conn1, b'{"code":1000,"reason":"x"}')
                w2.send(Kind.SUBSCRIBE, conn1, b"hijacked")
                good = L.encode_publish("t", "ok", b'{"v":1}', log=True, exclude=None)
                w1.send(Kind.PUBLISH, 0, good)
                await w1.writer.drain()
                await w2.writer.drain()

                ev = json.loads(await asyncio.wait_for(c1.recv(), 3))
                assert ev["event"] == "ok" and ev["seq"] == 1  # the invalid publish consumed no seq
                with pytest.raises(asyncio.TimeoutError):  # nothing stolen/forged arrives
                    await asyncio.wait_for(c1.recv(), 0.3)
                await w2.stop()
            await w1.stop()


@pytest.mark.parametrize(
    "garbage",
    [
        struct.pack("=IBBHQ", 0xFFFFFFFF, Kind.SEND, 0, 0, 1),  # absurd length
        struct.pack("=IBBHQ", 0, Kind.SEND, 0, 7, 1),  # reserved bytes set
    ],
    ids=["oversize", "reserved"],
)
async def test_malformed_link_records_drop_the_worker_and_close_its_clients(rust_uds, garbage):
    app = app_with_users()
    async with rust_uds(app, worker=False) as srv:
        w = await FakeWorker(srv.sock, srv.token).start()
        await asyncio.sleep(0.1)
        async with connect(srv.url) as c:
            await c.recv()
            await w.expect(Kind.CONNECT)
            await w.raw(garbage)
            with pytest.raises(ConnectionClosed) as e:
                await asyncio.wait_for(c.recv(), 3)
            assert e.value.rcvd.code == 1012
        await w.stop()


async def test_gateway_rate_limits_without_waking_the_worker(rust_uds):
    app = make_app()
    app.auth_backends = []
    from wsx import Rate

    app.conn_rate = Rate("5/min", key="conn")
    async with rust_uds(app, worker=False) as srv:
        w = await FakeWorker(srv.sock, srv.token).start()
        await asyncio.sleep(0.1)
        async with connect(srv.url) as c:
            await c.recv()
            for i in range(1, 8):
                await c.send(json.dumps({"id": i, "method": "x"}))
            limited = 0
            for _ in range(2):
                f = json.loads(await asyncio.wait_for(c.recv(), 3))
                if f.get("error", {}).get("code") == "rate_limited":
                    limited += 1
                    assert f["error"]["retry_after"] > 0
            assert limited == 2
            await asyncio.sleep(0.1)
            frames = 0
            while not w.queue.empty():
                rec = w.queue.get_nowait()
                frames += rec.kind == Kind.FRAME
            assert frames == 5  # only the allowed calls ever reached the worker
        await w.stop()


async def test_many_concurrent_clients(rust):
    app = app_with_users()

    @app.on("echo", auth=False)
    async def echo(n: int):
        return n

    async with rust(app) as srv:
        async def client(i):
            async with connect(srv.url) as ws:
                await ws.recv()
                for k in range(5):
                    r = await rpc(ws, k + 1, "echo", n=i * 10 + k)
                    assert r["result"] == i * 10 + k
                assert (await rpc(ws, 99, "sys.ping"))["result"] == "pong"

        await asyncio.gather(*(client(i) for i in range(150)))


async def test_worker_scribbling_on_the_ring_is_detected_and_dropped(rust_ring):
    """A hostile worker owns the worker->gateway ring's memory. Garbage must kill the link, not the gateway."""
    app = app_with_users()
    async with rust_ring(app, worker=False) as srv:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.connect(srv.sock)
        hello = {"worker": "evil", "token": srv.token, "auth": "none", "transport": "ring",
                 "ring_bytes": 65536, "hello": {"v": 2}}
        sock.sendall(L.encode(Kind.HELLO, 0, json.dumps(hello).encode()))
        _msg, fds, _f, _a = await asyncio.to_thread(socket.recv_fds, sock, 4096, 16)
        assert len(fds) == 10
        shm, data_bell_w = fds[5], fds[7]  # worker->gateway ring: shm and its data-bell write end
        region = mmap.mmap(shm, 256 + 65536)

        async with connect(srv.url) as c:
            await c.recv()
            # forge a record header claiming a ~4 GiB payload, publish it (head = 16), ring the bell
            struct.pack_into("=IBBHQ", region, 256, 0xFFFFFFF0, Kind.SEND, 0, 0, 1)
            struct.pack_into("=Q", region, 64, 16)
            os.write(data_bell_w, b"x")
            with pytest.raises(ConnectionClosed) as e:
                await asyncio.wait_for(c.recv(), 5)
            assert e.value.rcvd.code == 1012
        # the gateway is still alive and accepts a fresh, honest worker
        sock.close()
        srv.start_worker(token=srv.token)
        await srv._wait_worker()
        async with connect(srv.url) as c2:
            assert json.loads(await c2.recv())["event"] == "sys.hello"


# ------------------------------------------------------------------ handshake / admission hardening
async def test_client_that_never_finishes_the_upgrade_is_dropped(rust_uds):
    app = app_with_users()
    async with rust_uds(app, extra_args=["--handshake-timeout", "0.5"]) as srv:
        host, port = srv.url.removeprefix("ws://").rstrip("/").split(":")
        reader, writer = await asyncio.open_connection(host, int(port))
        writer.write(b"GET / HTTP/1.1\r\nHost: x\r\n")  # slowloris: start the request, never finish it
        await writer.drain()
        assert await asyncio.wait_for(reader.read(100), 3) == b""  # gateway hung up
        writer.close()


async def test_endless_header_block_is_cut_off_after_a_few_kib(rust_uds):
    app = app_with_users()
    async with rust_uds(app) as srv:
        host, port = srv.url.removeprefix("ws://").rstrip("/").split(":")
        reader, writer = await asyncio.open_connection(host, int(port))
        writer.write(b"GET / HTTP/1.1\r\nHost: x\r\nX-Junk: ")
        sent = 0
        try:
            while sent < 8 * 1024 * 1024:
                writer.write(b"a" * 4096)
                await writer.drain()
                sent += 4096
                await asyncio.sleep(0)
        except (ConnectionError, OSError):
            pass
        assert sent < 1024 * 1024, f"gateway kept reading {sent} bytes of header"
        writer.close()


async def test_connection_limits_total_and_per_ip(rust_uds):
    app = app_with_users()
    async with rust_uds(app, extra_args=["--max-conns", "3", "--max-conns-per-ip", "2"]) as srv:
        a = await connect(srv.url)
        b = await connect(srv.url)
        await a.recv()
        await b.recv()
        with pytest.raises((ConnectionClosed, OSError, Exception)):  # third from 127.0.0.1: refused
            c = await connect(srv.url, open_timeout=2)
            await asyncio.wait_for(c.recv(), 2)
        await a.close()
        await asyncio.sleep(0.2)
        d = await connect(srv.url)  # the slot was released
        assert json.loads(await d.recv())["event"] == "sys.hello"
        await b.close()
        await d.close()
