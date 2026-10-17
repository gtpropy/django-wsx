"""permessage-deflate: negotiated only when enabled, really smaller on the wire, safe against bombs."""

import asyncio
import json
import zlib

import wsx
from chat_memory import make_app
from websockets.asyncio.client import connect


def app():
    a = make_app(max_frame=1024 * 1024)

    @a.on("blob", auth=False)
    async def blob(n: int):
        return "abcdefgh" * n  # extremely compressible

    @a.on("echo", auth=False)
    async def echo(text: str):
        return len(text)

    return a


class CountingProxy:
    """Counts the bytes the server sends to the client (what compression is supposed to reduce)."""

    def __init__(self, target_host, target_port):
        self.target = (target_host, target_port)
        self.server_to_client = 0
        self.client_to_server = 0

    async def __aenter__(self):
        self.srv = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self.port = self.srv.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *exc):
        self.srv.close()
        await self.srv.wait_closed()

    async def _handle(self, cr, cw):
        sr, sw = await asyncio.open_connection(*self.target)

        async def pipe(r, w, attr):
            try:
                while data := await r.read(65536):
                    setattr(self, attr, getattr(self, attr) + len(data))
                    w.write(data)
                    await w.drain()
            except Exception:
                pass
            finally:
                w.close()

        await asyncio.gather(pipe(cr, sw, "client_to_server"), pipe(sr, cw, "server_to_client"))


async def test_compression_is_off_unless_enabled(rust):
    async with rust(app()) as srv:
        async with connect(srv.url) as ws:  # the client offers deflate by default
            assert not ws.protocol.extensions  # ...and the server declines
            await ws.recv()


async def test_negotiated_when_enabled_and_roundtrips(rust):
    async with rust(app(), extra_args=["--compress"]) as srv:
        async with connect(srv.url) as ws:
            assert [e.name for e in ws.protocol.extensions] == ["permessage-deflate"]
            await ws.recv()
            big = "x" * 200_000
            await ws.send(json.dumps({"id": 1, "method": "echo", "params": {"text": big}}))
            assert json.loads(await ws.recv())["result"] == 200_000
            await ws.send(json.dumps({"id": 2, "method": "blob", "params": {"n": 50_000}}))
            r = json.loads(await ws.recv())
            assert r["result"] == "abcdefgh" * 50_000


async def test_compression_really_shrinks_what_crosses_the_wire(rust):
    sizes = {}
    for label, args in (("off", []), ("on", ["--compress"])):
        async with rust(app(), extra_args=args) as srv:
            host, port = srv.url.removeprefix("ws://").rstrip("/").split(":")
            async with (
                CountingProxy(host, int(port)) as proxy,
                connect(f"ws://127.0.0.1:{proxy.port}/") as ws,
            ):
                await ws.recv()
                before = proxy.server_to_client
                await ws.send(
                    json.dumps({"id": 1, "method": "blob", "params": {"n": 40_000}})
                )  # 320 KB of text
                await ws.recv()
                sizes[label] = proxy.server_to_client - before
    assert sizes["off"] > 300_000
    assert sizes["on"] < sizes["off"] / 20, sizes  # highly repetitive JSON compresses by well over 20x


async def test_decompression_bombs_are_refused(rust):
    """A tiny compressed frame that expands past max_frame must close the connection, not allocate it."""
    async with rust(app(), extra_args=["--compress", "--max-frame", "65536"]) as srv:
        host, port = srv.url.removeprefix("ws://").rstrip("/").split(":")
        r, w = await asyncio.open_connection(host, int(port))
        w.write(
            (
                f"GET / HTTP/1.1\r\nHost: {host}:{port}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n"
                "Sec-WebSocket-Extensions: permessage-deflate\r\n\r\n"
            ).encode()
        )
        await asyncio.wait_for(r.readuntil(b"\r\n\r\n"), 5)
        bomb = json.dumps({"id": 1, "method": "echo", "params": {"text": "0" * 20_000_000}}).encode()
        z = zlib.compressobj(9, zlib.DEFLATED, -15)
        payload = z.compress(bomb) + z.flush(zlib.Z_SYNC_FLUSH)
        assert len(payload) < 65536 < len(bomb)  # small on the wire, huge once inflated
        mask = b"\x01\x02\x03\x04"
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        n = len(masked)
        head = bytes([0xC1])  # FIN + RSV1 + text
        head += bytes([0x80 | n]) if n < 126 else bytes([0x80 | 126]) + n.to_bytes(2, "big")
        w.write(head + mask + masked)
        await w.drain()
        # the server may send its hello frame first; read until the close frame (opcode 0x8) arrives
        data = b""
        try:
            while True:
                chunk = await asyncio.wait_for(r.read(65536), 10)
                if not chunk:
                    break
                data += chunk
        except ConnectionResetError:
            pass
        w.close()
        assert b"\x03\xf1frame_too_large" in data, data[-40:]  # close 1009


async def test_each_message_is_compressed_independently_by_default(rust):
    """No context takeover: the server's reply says so, which closes the cross-message size side channel."""
    async with rust(app(), extra_args=["--compress"]) as srv:
        host, port = srv.url.removeprefix("ws://").rstrip("/").split(":")
        r, w = await asyncio.open_connection(host, int(port))
        w.write(
            (
                f"GET / HTTP/1.1\r\nHost: {host}:{port}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n"
                "Sec-WebSocket-Extensions: permessage-deflate\r\n\r\n"
            ).encode()
        )
        head = (await asyncio.wait_for(r.readuntil(b"\r\n\r\n"), 5)).decode().lower()
        w.close()
        assert "101" in head.splitlines()[0]
        ext = [line for line in head.splitlines() if line.startswith("sec-websocket-extensions")][0]
        assert "server_no_context_takeover" in ext and "client_no_context_takeover" in ext


async def test_compressed_and_plain_clients_share_a_topic(rust):
    a = app()
    a.channel("shared:{n}", subscribe=True)
    from chat_memory import ALICE
    from wsx import StaticTokenAuth

    a.auth_backends = [StaticTokenAuth({"ta": ALICE})]
    async with rust(a, extra_args=["--compress"]) as srv:
        async with wsx.connect(srv.url, token="ta") as fast, connect(srv.url, compression=None) as plain:
            s1 = await fast.subscribe("shared:1")
            await plain.recv()
            await plain.send(json.dumps({"id": 1, "method": "sys.auth", "params": {"token": "ta"}}))
            await plain.recv()
            await plain.send(
                json.dumps({"id": 2, "method": "sys.subscribe", "params": {"topic": "shared:1"}})
            )
            await plain.recv()
            await a.publish("shared:1", "tick", {"pad": "z" * 5000})
            assert (await s1.next(3)).data.pad == "z" * 5000
            ev = json.loads(await asyncio.wait_for(plain.recv(), 3))
            assert ev["event"] == "tick" and ev["data"]["pad"] == "z" * 5000


def test_compression_flag_validation():
    import subprocess

    from gateways import GATEWAY_BIN

    r = subprocess.run(
        [str(GATEWAY_BIN), "--link-token", "0123456789abcdef", "--compress-level", "11"],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert r.returncode == 2 and "1..9" in r.stderr


async def test_wsx_run_passes_compress_flags_through():
    """`wsx run --compress` reaches the gateway: a deflate-offering client gets the extension."""
    import argparse
    import socket

    from wsx.cli import Supervisor

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    ns = argparse.Namespace(
        app="supervised_app:app",
        host="127.0.0.1",
        port=port,
        workers=1,
        threads=1,
        transport="uds",
        gateway=None,
        gateway_arg=None,
        socket=None,
        compress=True,
        compress_level=3,
    )
    sup = Supervisor(ns)
    sup.start_gateway()
    try:
        async with connect(f"ws://127.0.0.1:{port}/") as ws:
            assert [e.name for e in ws.protocol.extensions] == ["permessage-deflate"]
    finally:
        sup.stop()
