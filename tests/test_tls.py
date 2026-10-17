"""wss:// termination in the Rust gateway: verification, versions, certificate rotation, handshake abuse."""

import asyncio
import hashlib
import json
import shutil
import signal
import ssl
import subprocess
from pathlib import Path

import pytest
import wsx
from chat_memory import ALICE, make_app
from websockets.asyncio.client import connect
from wsx import StaticTokenAuth

pytestmark = pytest.mark.skipif(shutil.which("openssl") is None, reason="openssl not installed")

CNF = """[req]
distinguished_name=dn
x509_extensions=ext
prompt=no
[dn]
CN=localhost
[ext]
subjectAltName=DNS:localhost,IP:127.0.0.1
basicConstraints=critical,CA:TRUE
"""


def make_cert(dirpath: Path, name: str = "cert") -> tuple[Path, Path]:
    cnf = dirpath / "openssl.cnf"
    cnf.write_text(CNF)
    cert, key = dirpath / f"{name}.pem", dirpath / f"{name}.key"
    subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
         "-keyout", str(key), "-out", str(cert), "-days", "2", "-config", str(cnf)],
        check=True, capture_output=True,
    )
    return cert, key


def fingerprint(ws) -> str:
    return hashlib.sha256(ws.transport.get_extra_info("ssl_object").getpeercert(binary_form=True)).hexdigest()


def client_ctx(*certs: Path) -> ssl.SSLContext:
    ctx = ssl.create_default_context()
    for c in certs:
        ctx.load_verify_locations(cafile=str(c))
    return ctx


def tls_app():
    app = make_app()
    app.auth_backends = [StaticTokenAuth({"ta": ALICE})]
    return app


@pytest.fixture
def certs(tmp_path):
    return make_cert(tmp_path)


def wss(srv) -> str:
    return srv.url.replace("ws://127.0.0.1", "wss://localhost")


async def test_wss_end_to_end_with_verification(rust, certs):
    cert, key = certs
    async with rust(tls_app(), extra_args=["--tls-cert", str(cert), "--tls-key", str(key)]) as srv:
        async with wsx.connect(wss(srv), token="ta", ssl=client_ctx(cert)) as c:
            room = await c.rooms.create(name="over tls")
            assert room.name == "over tls"
        # an unverified default context must refuse the self-signed certificate
        with pytest.raises(ssl.SSLCertVerificationError):
            async with connect(wss(srv)):
                pass
        # a plaintext client talking to the TLS port gets nothing useful
        with pytest.raises(Exception):  # noqa: B017
            async with connect(srv.url, open_timeout=2, close_timeout=1) as ws:
                await asyncio.wait_for(ws.recv(), 2)


async def test_hostname_must_match_the_certificate(rust, certs):
    cert, key = certs
    async with rust(tls_app(), extra_args=["--tls-cert", str(cert), "--tls-key", str(key)]) as srv:
        bad_host = srv.url.replace("ws://127.0.0.1", "wss://localhost.invalid")
        with pytest.raises(Exception):  # noqa: B017
            async with connect(bad_host, ssl=client_ctx(cert), open_timeout=2):
                pass


async def test_tls_versions(rust, certs):
    cert, key = certs
    base = ["--tls-cert", str(cert), "--tls-key", str(key)]
    old = client_ctx(cert)
    old.maximum_version = ssl.TLSVersion.TLSv1_2
    async with rust(tls_app(), extra_args=base) as srv:
        async with connect(wss(srv), ssl=old) as ws:  # TLS 1.2 is accepted by default
            assert ws.transport.get_extra_info("ssl_object").version() == "TLSv1.2"
    async with rust(tls_app(), extra_args=[*base, "--tls-min-13"]) as srv:
        with pytest.raises(ssl.SSLError):
            async with connect(wss(srv), ssl=old, open_timeout=3):
                pass
        async with connect(wss(srv), ssl=client_ctx(cert)) as ws:
            assert ws.transport.get_extra_info("ssl_object").version() == "TLSv1.3"


async def test_certificate_rotation_on_sighup_keeps_existing_connections(rust, tmp_path, certs):
    cert, key = certs
    async with rust(tls_app(), extra_args=["--tls-cert", str(cert), "--tls-key", str(key)]) as srv:
        old_cert_bytes = cert.read_bytes()
        async with connect(wss(srv), ssl=client_ctx(cert)) as before:
            fp_old = fingerprint(before)
            await before.recv()

            new_cert, new_key = make_cert(tmp_path, "rotated")
            cert.write_bytes(new_cert.read_bytes())
            key.write_bytes(new_key.read_bytes())
            srv.proc.send_signal(signal.SIGHUP)
            await asyncio.sleep(0.5)

            ctx = client_ctx(cert)  # trusts the new certificate
            async with connect(wss(srv), ssl=ctx) as after:
                assert fingerprint(after) != fp_old  # new connections get the new certificate
                await after.recv()
            await before.send(json.dumps({"id": 1, "method": "sys.ping"}))  # the old connection is untouched
            assert json.loads(await asyncio.wait_for(before.recv(), 3))["result"] == "pong"
        assert cert.read_bytes() != old_cert_bytes


async def test_a_bad_reload_keeps_serving_the_previous_certificate(rust, certs):
    cert, key = certs
    async with rust(tls_app(), extra_args=["--tls-cert", str(cert), "--tls-key", str(key)]) as srv:
        async with connect(wss(srv), ssl=client_ctx(cert)) as ws:
            fp = fingerprint(ws)
        key.write_text("-----BEGIN PRIVATE KEY-----\ngarbage\n-----END PRIVATE KEY-----\n")
        srv.proc.send_signal(signal.SIGHUP)
        await asyncio.sleep(0.5)
        assert srv.proc.returncode is None  # still running
        async with connect(wss(srv), ssl=client_ctx(cert)) as ws:
            assert fingerprint(ws) == fp


def test_gateway_refuses_to_start_with_a_mismatched_key(tmp_path):
    from gateways import GATEWAY_BIN

    cert, _ = make_cert(tmp_path, "a")
    _, other_key = make_cert(tmp_path, "b")
    r = subprocess.run(
        [str(GATEWAY_BIN), "--listen", "127.0.0.1:0", "--worker-socket", "/tmp/wsx-tls-test.sock",
         "--link-token", "0123456789abcdef", "--tls-cert", str(cert), "--tls-key", str(other_key)],
        capture_output=True, text=True, timeout=10,
    )
    assert r.returncode != 0 and "do not match" in r.stderr
    r = subprocess.run([str(GATEWAY_BIN), "--link-token", "0123456789abcdef", "--tls-cert", str(cert)],
                       capture_output=True, text=True, timeout=10)
    assert r.returncode == 2 and "together" in r.stderr


async def test_tls_handshake_abuse_is_dropped_and_does_not_leak_slots(rust, certs):
    cert, key = certs
    args = ["--tls-cert", str(cert), "--tls-key", str(key), "--handshake-timeout", "0.5", "--max-conns", "3"]
    async with rust(tls_app(), extra_args=args) as srv:
        host, port = srv.url.removeprefix("ws://").rstrip("/").split(":")
        for _ in range(8):  # more connections than slots: each must be released after failing
            reader, writer = await asyncio.open_connection(host, int(port))
            writer.write(b"GET / HTTP/1.1\r\n\r\n")  # plaintext HTTP to a TLS port: not a ClientHello
            await writer.drain()
            await asyncio.wait_for(reader.read(100), 3)
            writer.close()
        reader, writer = await asyncio.open_connection(host, int(port))  # a silent peer: dropped by the timeout
        assert await asyncio.wait_for(reader.read(100), 3) == b""
        writer.close()
        await asyncio.sleep(0.2)
        async with connect(wss(srv), ssl=client_ctx(cert)) as ws:  # slots were all released
            assert json.loads(await ws.recv())["event"] == "sys.hello"
