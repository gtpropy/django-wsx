"""Several gateways acting as one: home-node sequencing, cross-node delivery, resume, degradation, peer security."""

import asyncio
import json
import socket

import pytest
import wsx
from gateways import RustGateway, free_port
from wsx import WSX, Conn, anyone
from wsx import link as L
from wsx.link import Kind

TOKEN = "cluster-token-0123456789"


def fnv(topic: str) -> int:
    h = 0xCBF29CE484222325
    for b in topic.encode():
        h = ((h ^ b) * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return h


def topic_homed_at(node: int, n: int, prefix: str = "t") -> str:
    for i in range(10_000):
        t = f"{prefix}:{i}"
        if fnv(t) % n == node:
            return t
    raise AssertionError


def make_app():
    app = WSX()
    app.channel("{a}:{b}", subscribe=anyone)

    @app.on("pub", auth=False)
    async def pub(topic: str, text: str):
        await app.publish(topic, "msg", {"text": text})
        return "ok"

    @app.on("typing", auth=False)
    async def typing(topic: str, conn: Conn):
        await app.pubsub.publish(topic, "typing", {"who": conn.id}, log=False, exclude=conn)
        return "ok"

    return app


class Mesh:
    def __init__(self, n=2, degrade="local"):
        self.n, self.degrade = n, degrade
        self.ports = [free_port() for _ in range(n)]
        self.addrs = [f"127.0.0.1:{p}" for p in self.ports]
        self.apps = [make_app() for _ in range(n)]
        self.gws: list[RustGateway] = []

    def gateway(self, i):
        return RustGateway(
            self.apps[i], transport="ring",
            extra_args=["--node", str(i), "--cluster", ",".join(self.addrs), "--cluster-token", TOKEN,
                        "--cluster-degrade", self.degrade],
        )

    async def __aenter__(self):
        for i in range(self.n):
            gw = self.gateway(i)
            await gw.__aenter__()
            self.gws.append(gw)
        await asyncio.sleep(1.2)  # peers dial with a short backoff
        return self

    async def __aexit__(self, *exc):
        for gw in self.gws:
            await gw.__aexit__(None, None, None)

    def url(self, i):
        return self.gws[i].url


@pytest.fixture
def mesh_cls(rust):
    return Mesh


async def collect(stream, n, timeout=5):
    return [await stream.next(timeout) for _ in range(n)]


async def test_events_cross_nodes_with_consistent_sequence_numbers(mesh_cls):
    async with mesh_cls() as m:
        for home in (0, 1):  # a topic whose sequencer is node 0, then one whose sequencer is node 1
            topic = topic_homed_at(home, 2, f"x{home}")
            async with wsx.connect(m.url(0)) as a, wsx.connect(m.url(1)) as b:
                sa, sb = await a.subscribe(topic), await b.subscribe(topic)
                for i in range(3):
                    await (a if i % 2 == 0 else b).call("pub", topic=topic, text=f"m{i}")  # publish from both nodes
                ea, eb = await collect(sa, 3), await collect(sb, 3)
                assert [e.seq for e in ea] == [1, 2, 3] == [e.seq for e in eb]
                assert [e.data.text for e in ea] == ["m0", "m1", "m2"] == [e.data.text for e in eb]


async def test_total_order_under_concurrent_publishers(mesh_cls):
    async with mesh_cls() as m:
        topic = topic_homed_at(0, 2, "order")
        async with wsx.connect(m.url(0)) as a, wsx.connect(m.url(1)) as b, wsx.connect(m.url(0)) as pa, wsx.connect(m.url(1)) as pb:
            sa, sb = await a.subscribe(topic), await b.subscribe(topic)
            await asyncio.gather(*(
                (pa if i % 2 == 0 else pb).call("pub", topic=topic, text=str(i)) for i in range(40)
            ))
            ea, eb = await collect(sa, 40, 10), await collect(sb, 40, 10)
            assert [e.seq for e in ea] == list(range(1, 41)) == [e.seq for e in eb]
            assert [e.data.text for e in ea] == [e.data.text for e in eb]  # every subscriber sees the same order


async def test_publisher_is_excluded_on_every_node(mesh_cls):
    async with mesh_cls() as m:
        for home in (0, 1):
            topic = topic_homed_at(home, 2, f"typing{home}")
            async with wsx.connect(m.url(0)) as a, wsx.connect(m.url(1)) as b:
                sa, sb = await a.subscribe(topic), await b.subscribe(topic)
                await a.call("typing", topic=topic)
                ev = await sb.next(3)
                assert ev.event == "typing" and ev.seq == 0  # ephemeral: no sequence number
                with pytest.raises(asyncio.TimeoutError):
                    await sa.next(0.4)  # the typist does not get its own event, on any home node


async def test_resume_works_on_a_node_that_is_not_the_topics_home(mesh_cls):
    async with mesh_cls() as m:
        topic = topic_homed_at(0, 2, "resume")
        async with wsx.connect(m.url(1)) as b, wsx.connect(m.url(0)) as pub:
            sb = await b.subscribe(topic)
            await pub.call("pub", topic=topic, text="one")
            assert (await sb.next(3)).data.text == "one"
            b._ws.transport.abort()
            await asyncio.sleep(0.1)
            await pub.call("pub", topic=topic, text="two")
            await pub.call("pub", topic=topic, text="three")
            got = [(await sb.next(10)).data.text for _ in range(2)]
            assert got == ["two", "three"]  # replayed from the local node's own log of the home's events


async def test_when_the_home_node_is_down_local_subscribers_still_get_events(mesh_cls):
    async with mesh_cls(degrade="local") as m:
        topic = topic_homed_at(1, 2, "degraded")  # sequenced by node 1
        async with wsx.connect(m.url(0)) as a, wsx.connect(m.url(0)) as pub:
            sa = await a.subscribe(topic)
            await m.gws[1].__aexit__(None, None, None)  # node 1 goes away
            await asyncio.sleep(0.5)
            await pub.call("pub", topic=topic, text="local only")
            ev = await sa.next(3)
            assert ev.data.text == "local only" and ev.seq == 0  # delivered, but visibly unsequenced


async def test_drop_policy_discards_instead(mesh_cls):
    async with mesh_cls(degrade="drop") as m:
        topic = topic_homed_at(1, 2, "dropped")
        async with wsx.connect(m.url(0)) as a, wsx.connect(m.url(0)) as pub:
            sa = await a.subscribe(topic)
            await m.gws[1].__aexit__(None, None, None)
            await asyncio.sleep(0.5)
            await pub.call("pub", topic=topic, text="lost")
            with pytest.raises(asyncio.TimeoutError):
                await sa.next(0.5)


async def test_cluster_heals_when_a_node_returns(mesh_cls):
    async with mesh_cls() as m:
        topic = topic_homed_at(1, 2, "heal")
        await m.gws[1].__aexit__(None, None, None)
        await asyncio.sleep(0.5)
        fresh = m.gateway(1)  # same cluster address, new process
        await fresh.__aenter__()
        m.gws[1] = fresh
        await asyncio.sleep(2.0)  # node 0 re-dials with backoff
        async with wsx.connect(m.url(0)) as a, wsx.connect(m.url(1)) as b:
            sa, sb = await a.subscribe(topic), await b.subscribe(topic)
            await a.call("pub", topic=topic, text="after the restart")
            ea, eb = await sa.next(5), await sb.next(5)
            assert ea.seq == eb.seq >= 1 and ea.data.text == eb.data.text  # sequenced again, delivered on both


async def test_worker_listeners_hear_publishes_from_other_nodes(mesh_cls):
    async with mesh_cls() as m:
        topic = "lq.shared"
        heard = asyncio.Event()
        m.apps[0].pubsub.listen(topic, lambda _t: heard.set())  # a worker on node 0 listens (live-query style)
        await asyncio.sleep(0.3)
        async with wsx.connect(m.url(1)) as c:
            await c.call("pub", topic=topic, text="changed")  # published through node 1
        await asyncio.wait_for(heard.wait(), 5)


async def test_peer_links_reject_bad_tokens_and_forged_events(mesh_cls):
    async with mesh_cls() as m:
        host, port = m.addrs[0].split(":")
        # wrong token: the connection is closed
        r, w = await asyncio.open_connection(host, int(port))
        w.write(L.encode(Kind.PEER_HELLO, 0, json.dumps({"node": 1, "token": "x" * 24}).encode()))
        await w.drain()
        assert await asyncio.wait_for(r.read(10), 3) == b""
        w.close()

        # right token, but node 1 is not the home of this topic, so its "event" must be ignored
        topic = topic_homed_at(0, 2, "forged")
        async with wsx.connect(m.url(0)) as victim:
            sv = await victim.subscribe(topic)
            r, w = await asyncio.open_connection(host, int(port))
            w.write(L.encode(Kind.PEER_HELLO, 0, json.dumps({"node": 1, "token": TOKEN}).encode()))
            frame = json.dumps({"event": "msg", "topic": topic, "seq": 99, "data": {"text": "forged"}}).encode()
            w.write(L.encode(Kind.PEER_EVENT, 0, L.encode_peer_event(topic, frame, 99)))
            w.write(L.encode(Kind.PEER_EVENT, 0, b"\x00" * 5))  # garbage is skipped, not fatal
            await w.drain()
            with pytest.raises(asyncio.TimeoutError):
                await sv.next(0.6)
            w.close()
            # the real mesh is unaffected
            async with wsx.connect(m.url(1)) as other:
                await other.call("pub", topic=topic, text="genuine")
                assert (await sv.next(3)).data.text == "genuine"


def test_gateway_flag_validation():
    import subprocess

    from gateways import GATEWAY_BIN

    base = [str(GATEWAY_BIN), "--link-token", "0123456789abcdef"]
    for args, msg in (
        (["--node", "0"], "together"),
        (["--node", "5", "--cluster", "a:1,b:2", "--cluster-token", "x" * 20], "index"),
        (["--node", "0", "--cluster", "a:1,b:2", "--cluster-token", "short"], "token"),
        (["--node", "0", "--cluster", "a:1,b:2", "--cluster-token", "x" * 20, "--cluster-degrade", "maybe"], "local|drop"),
    ):
        r = subprocess.run([*base, *args], capture_output=True, text=True, timeout=10)
        assert r.returncode == 2 and msg in r.stderr, (args, r.stderr)
    assert socket  # imported for parity with the other suites


# ------------------------------------------------------------------------------- TLS between gateways
def _cluster_cert(dirpath, name="wsx-cluster", fname="cluster"):
    """A private CA and a leaf certificate for ``name`` signed by it. Returns (ca_cert, leaf_cert, leaf_key)."""
    import subprocess

    def run(*args):
        subprocess.run(["openssl", *args], check=True, capture_output=True)

    ca_key, ca_cert = dirpath / f"{fname}-ca.key", dirpath / f"{fname}-ca.pem"
    run("req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-keyout", str(ca_key),
        "-out", str(ca_cert), "-days", "2", "-subj", f"/CN={fname}-test-ca", "-addext", "basicConstraints=critical,CA:TRUE",
        "-addext", "keyUsage=critical,keyCertSign,cRLSign")
    key, csr, cert = dirpath / f"{fname}.key", dirpath / f"{fname}.csr", dirpath / f"{fname}.pem"
    run("req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-keyout", str(key),
        "-out", str(csr), "-subj", f"/CN={name}")
    ext = dirpath / f"{fname}.ext"
    ext.write_text(f"subjectAltName=DNS:{name}\nbasicConstraints=CA:FALSE\nextendedKeyUsage=serverAuth\n")
    run("x509", "-req", "-in", str(csr), "-CA", str(ca_cert), "-CAkey", str(ca_key), "-CAcreateserial",
        "-out", str(cert), "-days", "2", "-extfile", str(ext))
    return ca_cert, cert, key


class TlsMesh(Mesh):
    def __init__(self, cert, key, ca, name="wsx-cluster", **kw):
        super().__init__(**kw)
        self.tls_args = ["--cluster-cert", str(cert), "--cluster-key", str(key), "--cluster-ca", str(ca), "--cluster-name", name]

    def gateway(self, i):
        gw = super().gateway(i)
        gw.extra += self.tls_args
        return gw


async def test_peer_links_can_be_encrypted_and_verified(rust, tmp_path):
    import shutil

    if shutil.which("openssl") is None:
        pytest.skip("openssl not installed")
    ca, cert, key = _cluster_cert(tmp_path)
    async with TlsMesh(cert, key, ca) as m:
        topic = topic_homed_at(1, 2, "tls")
        async with wsx.connect(m.url(0)) as a, wsx.connect(m.url(1)) as b:
            sa, sb = await a.subscribe(topic), await b.subscribe(topic)
            await a.call("pub", topic=topic, text="encrypted hop")
            ea, eb = await sa.next(5), await sb.next(5)
            assert ea.seq == eb.seq == 1 and eb.data.text == "encrypted hop"
        # a plaintext peer cannot talk to a TLS cluster port, even with the right token
        host, port = m.addrs[0].split(":")
        r, w = await asyncio.open_connection(host, int(port))
        w.write(L.encode(Kind.PEER_HELLO, 0, json.dumps({"node": 1, "token": TOKEN}).encode()))
        await w.drain()
        assert await asyncio.wait_for(r.read(10), 6) != b"hello"  # not accepted as a peer (TLS alert or EOF)
        w.close()


async def test_peers_that_cannot_verify_each_other_do_not_link(rust, tmp_path):
    import shutil

    if shutil.which("openssl") is None:
        pytest.skip("openssl not installed")
    _ca, cert, key = _cluster_cert(tmp_path)
    other_ca, _c, _k = _cluster_cert(tmp_path, fname="other")
    async with TlsMesh(cert, key, other_ca) as m:  # dialers trust a different CA than the one that signed the servers
        topic = topic_homed_at(1, 2, "untrusted")
        async with wsx.connect(m.url(0)) as a, wsx.connect(m.url(0)) as pub:
            sa = await a.subscribe(topic)
            await pub.call("pub", topic=topic, text="x")
            ev = await sa.next(3)
            assert ev.seq == 0  # the home node was unreachable, so this was only a local, unsequenced delivery


def test_cluster_tls_flags_must_come_together():
    import subprocess

    from gateways import GATEWAY_BIN

    r = subprocess.run(
        [str(GATEWAY_BIN), "--link-token", "0123456789abcdef", "--node", "0", "--cluster", "127.0.0.1:1,127.0.0.1:2",
         "--cluster-token", "x" * 20, "--cluster-cert", "a.pem"],
        capture_output=True, text=True, timeout=10,
    )
    assert r.returncode == 2 and "together" in r.stderr
