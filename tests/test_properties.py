"""Property tests: untrusted input never crashes anything, and the invariants always hold."""

import asyncio
import json

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from wsx import WSX, Permission, Rate, StaticTokenAuth
from wsx.authentication import JWTAuth
from wsx.db import CursorSigner
from wsx.errors import APIError, InvalidRequest
from wsx.link import Decoder, LinkError
from wsx.protocol import parse
from wsx.serializers import CharField, IntegerField
from wsx.throttling import RateLimiter

NO_HEALTH = settings(suppress_health_check=[HealthCheck.function_scoped_fixture], deadline=None)


@given(st.binary(max_size=2000))
def test_parse_only_ever_raises_api_errors(data):
    try:
        frames = parse(data)
    except APIError:
        return
    assert frames  # accepted input yields at least one frame


json_values = st.recursive(
    st.none() | st.booleans() | st.integers() | st.floats(allow_nan=False) | st.text(max_size=20),
    lambda c: st.lists(c, max_size=4) | st.dictionaries(st.text(max_size=8), c, max_size=4),
    max_leaves=12,
)


@given(json_values)
def test_parse_of_arbitrary_valid_json_is_total(value):
    try:
        parse(json.dumps(value))
    except APIError:
        pass


@given(st.text(max_size=300))
def test_jwt_verify_is_total(token):
    assert JWTAuth("k" * 32).verify(token) is None


@given(st.text(max_size=200))
def test_cursor_decode_only_raises_invalid_request(token):
    try:
        CursorSigner(b"k" * 32).decode(token)
    except InvalidRequest:
        pass


@given(st.lists(json_values, max_size=6))
def test_cursor_roundtrip(values):
    s = CursorSigner(b"k" * 32)
    flat = json.dumps(values, allow_nan=False) if _finite(values) else None
    if flat is None:
        with pytest.raises(ValueError):
            s.encode([v for v in values if isinstance(v, float) and v in (float("inf"), float("-inf"))] or [float("inf")])
        return
    assert s.decode(s.encode(values)) == json.loads(flat)


def _finite(values):
    import math

    return not any(isinstance(v, float) and not math.isfinite(v) for v in values) and _deep_finite(values)


def _deep_finite(v):
    import math

    if isinstance(v, float):
        return math.isfinite(v)
    if isinstance(v, list):
        return all(_deep_finite(i) for i in v)
    if isinstance(v, dict):
        return all(_deep_finite(i) for i in v.values())
    return True


@given(st.binary(max_size=4000), st.integers(min_value=1, max_value=64))
def test_link_decoder_is_total_for_any_chunking(data, chunk):
    d = Decoder(max_payload=1024)
    try:
        for i in range(0, len(data), chunk):
            for rec in d.feed(data[i : i + chunk]):
                assert len(rec.payload) <= 1024
    except LinkError:
        pass


@given(st.lists(st.tuples(st.floats(min_value=0, max_value=2), st.sampled_from("abc")), min_size=1, max_size=60))
def test_rate_limiter_never_grants_more_than_the_bucket_allows(steps):
    rate = Rate("5/sec")
    rl = RateLimiter()
    now, granted = 0.0, {"a": 0, "b": 0, "c": 0}
    for dt, key in steps:
        now += dt
        if rl.check(key, rate, now=now) is None:
            granted[key] += 1
    for key, n in granted.items():
        # capacity plus what refilled over the whole window
        assert n <= 5 + now * 5 + 1e-6, (key, n, now)


@given(st.one_of(st.booleans(), st.text(max_size=5), st.floats(), st.lists(st.integers(), max_size=2), st.none()))
def test_integer_field_never_accepts_non_integers(value):
    from wsx.errors import Invalid

    with pytest.raises(Invalid):
        IntegerField().run_validation(value)


@given(st.text(max_size=40), st.integers(min_value=1, max_value=20))
def test_char_field_enforces_max_length(text, limit):
    from wsx.errors import Invalid

    try:
        out = CharField(max_length=limit, allow_blank=True).run_validation(text)
        assert len(out) <= limit
    except Invalid:
        pass


class Const(Permission):
    def __init__(self, v):
        self.v = v

    async def check(self, request, ctx):
        return self.v


def tree(depth):
    leaf = st.booleans().map(lambda v: (Const(v), v))
    if depth == 0:
        return leaf
    sub = tree(depth - 1)
    return st.one_of(
        leaf,
        st.tuples(sub, sub).map(lambda t: (t[0][0] & t[1][0], t[0][1] and t[1][1])),
        st.tuples(sub, sub).map(lambda t: (t[0][0] | t[1][0], t[0][1] or t[1][1])),
        sub.map(lambda t: (~t[0], not t[1])),
    )


@given(tree(3))
def test_permission_algebra_matches_boolean_algebra(pair):
    perm, expected = pair
    assert asyncio.run(perm.check(None, None)) is expected


@NO_HEALTH
@given(st.lists(st.binary(max_size=300), min_size=1, max_size=8))
def test_random_frames_never_break_a_connection(frames):
    async def go():
        app = WSX(auth=[StaticTokenAuth({})])

        @app.on("ping", auth=False)
        async def ping():
            return "pong"

        async with app.test_client() as c:
            for f in frames:
                await c.send_raw(f)
            await asyncio.sleep(0)
            assert await c.call("ping") == "pong"

    asyncio.run(go())
