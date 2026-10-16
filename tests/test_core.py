import asyncio
import time

import msgspec
import pytest
from wsx import (
    WSX,
    APIView,
    Depends,
    Rate,
    Raw,
    Response,
    StaticTokenAuth,
    User,
    anyone,
    authed,
    owner,
    perm,
    staff,
)
from wsx.authentication import JWTAuth, encode_jwt
from wsx.db import CursorSigner
from wsx.errors import Invalid, InvalidRequest, ValidationFailed
from wsx.serializers import CharField, IntegerField, ListField, Serializer, SerializerMethodField
from wsx.testing import RemoteError
from wsx.throttling import RateLimiter

ALICE = {"id": 1, "name": "alice", "is_authenticated": True}
STAFF = {"id": 2, "name": "root", "is_staff": True}


# ---------------------------------------------------------------- function layer
async def test_function_routes_di_and_strict_scalars():
    app = WSX()

    class Say(msgspec.Struct):
        room: str
        text: str

    def whoami(user: User):
        return user["name"]

    @app.on("add", auth=False)
    async def add(a: int, b: int = 10):
        return a + b

    @app.on("say")
    async def say(msg: Say, who=Depends(whoami)):
        return {"room": msg.room, "from": who}

    @app.on("blocking", auth=False)
    def blocking(x: int):  # sync handlers run in a thread
        time.sleep(0.01)
        return x * 2

    async with app.test_client(user=ALICE) as c:
        assert await c.call("add", a=1) == 11
        assert await c.call("add", a=1, b=2) == 3
        assert await c.call("say", room="r", text="t") == {"room": "r", "from": "alice"}
        assert await c.call("blocking", x=4) == 8
        with pytest.raises(RemoteError) as e:
            await c.call("add", a="1")  # no str -> int coercion
        assert e.value.code == "validation_failed" and "a" in e.value.data["fields"]
        with pytest.raises(RemoteError) as e:
            await c.call("say", room="r")
        assert "text" in e.value.data["fields"]
        with pytest.raises(RemoteError) as e:
            await c.call("nope")
        assert e.value.code == "method_not_found"


async def test_dependency_is_cached_per_call():
    app = WSX()
    calls = []

    def dep():
        calls.append(1)
        return "v"

    @app.on("x", auth=False)
    async def x(a=Depends(dep), b=Depends(dep)):
        return [a, b]

    async with app.test_client() as c:
        assert await c.call("x") == ["v", "v"]
        assert len(calls) == 1


async def test_groups_defaults_and_overrides():
    app = WSX()
    g = app.group("chat", auth=False)

    @g.on
    async def hi():
        return "hi"

    @g.on(auth=True)
    async def secret():
        return "s"

    async with app.test_client() as c:
        assert await c.call("chat.hi") == "hi"
        with pytest.raises(RemoteError) as e:
            await c.call("chat.secret")
        assert e.value.code == "unauthenticated"


async def test_response_meta_raw_and_envelope_off():
    app = WSX()

    @app.on("meta", auth=False)
    async def meta():
        return Response({"a": 1}, meta={"took_ms": 3})

    @app.on("raw", auth=False)
    async def raw():
        return Raw({"type": "custom", "payload": [1, 2]})

    @app.on("pre", auth=False)
    async def pre():
        return Raw(b'{"already":"encoded"}')

    @app.on("bare", auth=False, envelope=False)
    async def bare():
        return {"no": "envelope"}

    async with app.test_client() as c:
        assert await c.call("meta") == {"a": 1}
        for m, expected in (
            ("raw", {"type": "custom", "payload": [1, 2]}),
            ("pre", {"already": "encoded"}),
            ("bare", {"no": "envelope"}),
        ):
            await c.send_raw(msgspec.json.encode({"id": 9, "method": m}))
            frame = await c.next_frame()
            assert frame == expected  # exactly the user's frame, no id/result wrapper


# ------------------------------------------------------------------- APIView
async def test_apiview_verbs_and_permissions():
    app = WSX()

    class EchoView(APIView):
        permission_classes = [authed]

        async def post(self, request, text: str):
            return Response({"echo": text, "by": request.user["name"]})

        async def get(self):
            return "ok"

    class AdminView(APIView):
        permission_classes = [staff]

        async def delete(self):
            return "gone"

    app.include(EchoView, AdminView)
    async with app.test_client(user=ALICE) as a, app.test_client(user=STAFF) as s:
        assert await a.call("echo.post", text="hi") == {"echo": "hi", "by": "alice"}
        assert await a.call("echo.get") == "ok"
        with pytest.raises(RemoteError) as e:
            await a.call("admin.delete")
        assert e.value.code == "forbidden"
        assert await s.call("admin.delete") == "gone"


# ------------------------------------------------------- streams / ordering
async def test_stream_chunks_and_cancel():
    app = WSX()

    @app.on("count", auth=False)
    async def count(n: int):
        for i in range(n):
            yield i

    started = asyncio.Event()

    @app.on("forever", auth=False)
    async def forever():
        started.set()
        while True:
            await asyncio.sleep(0.01)
            yield 1

    async with app.test_client() as c:
        assert await c.call("count", n=3) == [0, 1, 2]
        task = asyncio.create_task(c.call("forever", _timeout=0.3))
        await started.wait()
        await c.send_raw(msgspec.json.encode({"cancel": 2}))  # ids are 1 (count) and 2 (forever)
        with pytest.raises(asyncio.TimeoutError):
            await task


async def test_calls_to_one_resource_run_in_order():
    app = WSX()
    log = []

    @app.on("seq.slow", auth=False)
    async def slow():
        await asyncio.sleep(0.05)
        log.append("slow")

    @app.on("seq.fast", auth=False)
    async def fast():
        log.append("fast")

    @app.on("other.fast", auth=False)
    async def other():
        log.append("other")

    async with app.test_client() as c:
        await asyncio.gather(c.call("seq.slow"), c.call("seq.fast"), c.call("other.fast"))
    assert log == ["other", "slow", "fast"]  # same lane is ordered, other lanes are not blocked


async def test_inflight_limit():
    app = WSX(inflight=2)
    gate = asyncio.Event()

    @app.on("hold", auth=False)
    async def hold():
        await gate.wait()
        return 1

    async with app.test_client() as c:
        t1 = asyncio.create_task(c.call("hold"))
        t2 = asyncio.create_task(c.call("hold"))
        await asyncio.sleep(0.02)
        with pytest.raises(RemoteError) as e:
            await c.call("hold")
        assert e.value.code == "rate_limited"
        gate.set()
        assert await t1 == 1 and await t2 == 1


async def test_batch_returns_per_call_results_and_errors():
    app = WSX()

    @app.on("add", auth=False)
    async def add(a: int, b: int):
        return a + b

    async with app.test_client() as c:
        r = await c.batch(("add", {"a": 1, "b": 2}), ("add", {"a": "x", "b": 2}), ("nope", {}))
        assert r[0] == 3
        assert isinstance(r[1], RemoteError) and r[1].code == "validation_failed"
        assert isinstance(r[2], RemoteError) and r[2].code == "method_not_found"


# ----------------------------------------------------------------- unexpected
async def test_unexpected_exception_is_sanitised_and_hooked():
    app = WSX()
    seen = []

    @app.on_error
    def hook(exc, request):
        seen.append((type(exc).__name__, request.method))

    @app.on("boom", auth=False)
    async def boom():
        raise RuntimeError("db password is hunter2")

    async with app.test_client() as c:
        with pytest.raises(RemoteError) as e:
            await c.call("boom")
        assert e.value.code == "server_error"
        assert "hunter2" not in str(e.value.message) and "hunter2" not in str(e.value.data)
    assert seen == [("RuntimeError", "boom")]


async def test_invalid_raised_in_handler_becomes_validation_error():
    app = WSX()

    @app.on("v", auth=False)
    async def v():
        raise Invalid("nope")

    async with app.test_client() as c:
        with pytest.raises(RemoteError) as e:
            await c.call("v")
        assert e.value.code == "validation_failed"


# ---------------------------------------------------------------------- JWT
SECRET = "s3cret-s3cret-s3cret"


def tok(claims, secret=SECRET, alg="HS256"):
    return encode_jwt(claims, secret, alg)


async def test_jwt_accepts_valid_and_rejects_attacks():
    auth = JWTAuth(SECRET)
    now = time.time()
    good = tok({"sub": "1", "exp": now + 60})
    assert auth.verify(good)["sub"] == "1"
    assert auth.verify(tok({"sub": "1", "exp": now - 60})) is None  # expired
    assert auth.verify(tok({"sub": "1", "nbf": now + 3600})) is None  # not yet valid
    assert auth.verify(tok({"sub": "1"}, secret="other-secret-other")) is None  # bad signature
    assert auth.verify(good[:-2] + "AA") is None  # tampered signature
    h, b, _ = good.split(".")
    assert auth.verify(f"{h}.{b}.") is None
    import base64
    import json

    none_head = base64.urlsafe_b64encode(json.dumps({"alg": "none"}).encode()).rstrip(b"=").decode()
    assert auth.verify(f"{none_head}.{b}.") is None  # alg=none
    assert auth.verify("garbage") is None
    assert JWTAuth(SECRET, algorithms=("HS512",)).verify(good) is None  # algorithm pinned
    assert JWTAuth(SECRET, audience="a").verify(good) is None
    assert JWTAuth(SECRET, issuer="me").verify(tok({"exp": now + 60, "iss": "x"})) is None


async def test_jwt_end_to_end_via_sys_auth():
    async def load(claims):
        return {"id": int(claims["sub"]), "name": "u", "is_authenticated": True}

    app = WSX(auth=[JWTAuth(SECRET, load_user=load)])

    @app.on("me")
    async def me(user: User):
        return user["id"]

    async with app.test_client() as c:
        await c.call("sys.auth", token=tok({"sub": "7", "exp": time.time() + 60}))
        assert await c.call("me") == 7


# --------------------------------------------------------- channels / resume
async def test_channels_subscribe_rules_and_resume():
    app = WSX()
    app.channel("public:{name}", subscribe=anyone)
    app.channel("user:{uid}", subscribe=lambda req, v: str(req.user["id"]) == v["uid"])
    app.channel("closed:{x}", subscribe=False)

    async with app.test_client(user=ALICE) as c, app.test_client() as anon:
        assert (await c.call("sys.subscribe", topic="user:1"))["topic"] == "user:1"
        with pytest.raises(RemoteError) as e:
            await c.call("sys.subscribe", topic="user:2")
        assert e.value.code == "forbidden"
        with pytest.raises(RemoteError):
            await c.call("sys.subscribe", topic="closed:1")
        with pytest.raises(RemoteError):
            await c.call("sys.subscribe", topic="unknown:1")  # unknown topics are denied
        assert (await anon.call("sys.subscribe", topic="public:news"))["topic"] == "public:news"

        for i in range(3):
            await app.publish("user:1", "tick", {"i": i})
        first = await c.next_event("tick")
        assert first.seq == 1
        await c.next_event("tick")
        await c.next_event("tick")
        # reconnect-style resume from seq 1 replays 2 and 3
        res = await c.call("sys.resume", topics={"user:1": 1})
        assert res.gaps == []
        assert [(await c.next_event("tick")).seq for _ in range(2)] == [2, 3]
        # a gap beyond the replay buffer is reported
        app.pubsub.replay_size = 2
        app.pubsub._log.clear()
        await app.publish("user:1", "tick", {})
        await app.publish("user:1", "tick", {})
        await app.publish("user:1", "tick", {})
        assert (await c.call("sys.resume", topics={"user:1": 1})).gaps == ["user:1"]


# --------------------------------------------------------------- serializers
def test_serializer_validation_and_hooks():
    class S(Serializer):
        name = CharField(max_length=5)
        age = IntegerField(min_value=0, required=False, default=7)
        tags = ListField(CharField(), required=False)
        shout = SerializerMethodField()

        def validate_name(self, v):
            if v == "bad":
                raise Invalid("not allowed")
            return v

        def validate(self, attrs):
            if attrs.get("name") == "x" and attrs.get("age") == 0:
                raise Invalid("combo")
            return attrs

        def get_shout(self, obj):
            return obj["name"].upper()

    ok = S(data={"name": " ab ", "tags": ["x"]})
    assert ok.is_valid() and ok.validated_data == {"name": "ab", "age": 7, "tags": ["x"]}
    assert S(instance={"name": "ab", "age": 1}).data["shout"] == "AB"

    for data, key in (
        ({}, "name"),
        ({"name": 5}, "name"),
        ({"name": "toolong"}, "name"),
        ({"name": "bad"}, "name"),
        ({"name": "ok", "age": "3"}, "age"),  # strings are not integers
        ({"name": "ok", "age": True}, "age"),  # bools are not integers
        ({"name": "ok", "tags": [1]}, "tags"),
        ({"name": "x", "age": 0}, "non_field_errors"),
    ):
        s = S(data=data)
        assert not s.is_valid() and key in s.errors, (data, s.errors)
    with pytest.raises(ValidationFailed):
        S(data={}).is_valid(raise_exception=True)
    many = S(data=[{"name": "a"}, {"name": "b"}], many=True)
    assert many.is_valid() and len(many.validated_data) == 2
    partial = S(data={"age": 3}, partial=True)
    assert partial.is_valid() and partial.validated_data == {"age": 3}


# ------------------------------------------------------------ rate limiting
def test_token_bucket_math_and_isolation():
    rl = RateLimiter()
    rate = Rate("2/sec")
    assert rl.check("a", rate, now=0.0) is None
    assert rl.check("a", rate, now=0.0) is None
    retry = rl.check("a", rate, now=0.0)
    assert retry == pytest.approx(0.5)
    assert rl.check("b", rate, now=0.0) is None  # other keys unaffected
    assert rl.check("a", rate, now=0.6) is None  # refilled


def test_rate_limiter_memory_is_bounded():
    rl = RateLimiter(max_keys=100)
    for i in range(1000):
        rl.check(f"k{i}", Rate("1/min"), now=0.0)
    assert len(rl._buckets) <= 100


def test_invalid_rate_spec():
    with pytest.raises(ValueError):
        _ = Rate("lots").capacity


async def test_anonymous_clients_do_not_share_a_bucket():
    app = WSX()

    @app.on("p", auth=False, rate=Rate("1/min"))
    async def p():
        return 1

    async with app.test_client() as a, app.test_client() as b:
        assert await a.call("p") == 1
        with pytest.raises(RemoteError):
            await a.call("p")
        assert await b.call("p") == 1  # the old code keyed every anonymous user as "anon"


# ------------------------------------------------------------------ cursors
def test_cursor_signer_roundtrip_and_tamper():
    s = CursorSigner(b"k" * 32)
    token = s.encode([3, "x", None])
    assert s.decode(token) == [3, "x", None]
    assert CursorSigner(b"z" * 32).decode.__self__ is not s
    for bad in (token[:-1] + ("A" if token[-1] != "A" else "B"), "", "!!!", token + "x"):
        with pytest.raises(InvalidRequest):
            s.decode(bad)
    with pytest.raises(InvalidRequest):
        CursorSigner(b"z" * 32).decode(token)


# ------------------------------------------------------- permission algebra
async def test_permission_algebra_object_and_action_levels():
    from types import SimpleNamespace

    from wsx.inject import CallContext
    from wsx.request import Request

    app = WSX()

    class Obj:
        def __init__(self, o):
            self.owner = o

    async def verdict(p, user, obj=None, authed_=True):
        conn = app.new_conn()
        if authed_:
            conn.set_user(user)
        req = Request(app, conn, "m", {})
        ctx = CallContext(req, app, resource=SimpleNamespace(owner_field="owner"))
        ok = await p.check(req, ctx)
        if ok and obj is not None:
            ok = await p.check_object(req, ctx, obj)
        return ok

    mine, theirs = Obj(ALICE), Obj({"id": 99})
    p = authed & (owner | staff)
    assert await verdict(p, ALICE, mine)
    assert not await verdict(p, ALICE, theirs)
    assert await verdict(p, STAFF, theirs)
    assert not await verdict(p, ALICE, mine, authed_=False)
    assert await verdict(p, ALICE)  # action level: owner is object-only, vacuous
    assert not await verdict(~authed, ALICE)
    assert await verdict(~staff, ALICE)

    @perm
    async def is_alice(request):
        return request.user["name"] == "alice"

    app.include  # noqa: B018
    assert await verdict(is_alice, ALICE)
    assert not await verdict(is_alice, STAFF)


async def test_failing_permission_function_denies_instead_of_allowing():
    app = WSX()

    @perm
    async def broken(request, missing: int):  # needs a param the call never provides
        return True

    @app.on("x", perm=broken)
    async def x():
        return 1

    async with app.test_client(user=ALICE) as c:
        with pytest.raises(RemoteError) as e:
            await c.call("x")
        assert e.value.code in {"forbidden", "validation_failed"}  # never success


async def test_static_auth_backend_constant_time_path():
    b = StaticTokenAuth({"abc": "user"})
    assert (await b.authenticate("abc", {}))[0] == "user"
    assert await b.authenticate("abd", {}) is None
