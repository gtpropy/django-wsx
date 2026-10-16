"""Django-specific behavior: transactions, lane concurrency, query counts, session/JWT auth."""

import asyncio
import threading
import time

import pytest
from wsx import WSX
from wsx.testing import RemoteError

pytest.importorskip("django")


@pytest.fixture
def dj():
    from worlds import DjangoWorld

    w = DjangoWorld()
    yield w
    w.close()


async def test_failed_hook_rolls_the_whole_write_back(dj):
    from django_chat.models import Room
    from django_chat.ws import Rooms

    class Broken(Rooms):
        name = "broken"

        async def created(self, obj):
            await super().created(obj)
            raise RuntimeError("boom after the insert")

    app = WSX(db=__import__("wsx.contrib.django", fromlist=["DjangoBackend"]).DjangoBackend(), secret="s")
    app.include(Broken)
    async with app.test_client(user=dj.alice) as c:
        with pytest.raises(RemoteError) as e:
            await c.broken.create(name="ghost")
        assert e.value.code == "server_error"
    assert not await asyncio.to_thread(Room.objects.filter(name="ghost").exists)  # the insert was rolled back


async def test_events_are_only_published_after_commit_and_never_on_rollback(dj):
    from django_chat.ws import Messages

    class Flaky(Messages):
        name = "flaky"

        async def created(self, obj):
            raise RuntimeError("fail after insert, before commit")

    app = dj.make()
    app.include(Flaky)
    async with app.test_client(user=dj.alice) as a:
        room = await a.rooms.create(name="r")
        await a.flaky.watch(room=room.id)
        with pytest.raises(RemoteError):
            await a.flaky.create(room=room.id, text="never visible")
        assert a.no_event("flaky")  # subscribers never see data from a rolled-back transaction


async def test_blocking_orm_calls_run_in_parallel_on_separate_lanes(dj):
    from django.db import connection
    from wsx.contrib.django import default_executor

    ex = default_executor()
    seen: set[int] = set()
    barrier = threading.Barrier(4, timeout=5)  # only passes if 4 calls are really running at once

    def work():
        seen.add(threading.get_ident())
        barrier.wait()
        connection.ensure_connection()
        return threading.get_ident()

    idents = await asyncio.gather(*(ex.run(work) for _ in range(4)))
    assert len(set(idents)) == 4


async def test_event_loop_stays_responsive_during_slow_queries(dj):
    from wsx.contrib.django import default_executor

    ex = default_executor()
    ticks = 0

    async def ticker():
        nonlocal ticks
        while True:
            await asyncio.sleep(0.01)
            ticks += 1

    t = asyncio.create_task(ticker())
    await asyncio.gather(*(ex.run(time.sleep, 0.3) for _ in range(4)))
    t.cancel()
    assert ticks >= 15  # the loop kept running while four "queries" blocked their threads


async def test_transaction_pins_one_lane_and_does_not_deadlock_under_contention(dj):
    from django.db import connection
    from wsx.contrib.django import DjangoBackend, default_executor

    be = DjangoBackend()
    ex = default_executor()

    async def tx():
        async with be.atomic():
            first = await ex.run(threading.get_ident)
            await asyncio.sleep(0.01)
            second = await ex.run(threading.get_ident)
            assert first == second  # same thread == same connection for the whole transaction
            assert await ex.run(lambda: connection.in_atomic_block)

    await asyncio.wait_for(asyncio.gather(*(tx() for _ in range(12))), 10)  # 12 transactions, 4 lanes


async def test_listing_does_not_run_one_query_per_row(dj):
    import wsx.contrib.django.executor as exmod
    from django.db import connection

    app = dj.make()
    async with app.test_client(user=dj.alice) as c:
        for i in range(5):
            await c.rooms.create(name=f"r{i}")
        counts = []
        original = exmod._cleanup_run

        def counting(fn):
            n = []
            with connection.execute_wrapper(lambda ex, sql, params, many, ctx: (n.append(sql), ex(sql, params, many, ctx))[1]):
                try:
                    return original(fn)
                finally:
                    counts.append(len(n))

        exmod._cleanup_run = counting
        try:
            page = await c.rooms.list(limit=5)
        finally:
            exmod._cleanup_run = original
        assert len(page["items"]) == 5
        assert sum(counts) <= 2, f"expected a single list query, ran {sum(counts)}"  # owner joined, count annotated


async def test_session_auth_cookie_flow_and_origin_requirement(dj):
    from django.contrib.sessions.backends.db import SessionStore
    from wsx.contrib.django import DjangoBackend, SessionAuth

    with pytest.raises(ValueError, match="origins"):
        WSX(db=DjangoBackend(), auth=[SessionAuth()])  # cookie auth without an Origin allowlist is refused

    store = SessionStore()
    store["_auth_user_id"] = str(dj.alice.pk)
    store["_auth_user_backend"] = "django.contrib.auth.backends.ModelBackend"
    store["_auth_user_hash"] = dj.alice.get_session_auth_hash()
    await asyncio.to_thread(store.create)

    app = WSX(db=DjangoBackend(), secret="s", auth=[SessionAuth()], origins=["https://app.example"])

    @app.on("whoami")
    async def whoami(request):
        return request.user.username

    good = {"headers": [(b"cookie", f"sessionid={store.session_key}".encode())]}
    async with app.test_client(scope=good) as c:
        assert await c.call("whoami") == "alice"  # authenticated by the handshake cookie alone

    for bad in (b"sessionid=not-a-real-session", b"other=1", b"", b"sessionid=" + b"x" * 40):
        async with app.test_client(scope={"headers": [(b"cookie", bad)]}) as c:
            with pytest.raises(RemoteError) as e:
                await c.call("whoami")
            assert e.value.code == "unauthenticated"

    # a session whose password hash no longer matches (password changed / logout-all) is rejected
    dj.alice.set_password("new-password")
    await asyncio.to_thread(dj.alice.save)
    async with app.test_client(scope=good) as c:
        with pytest.raises(RemoteError):
            await c.call("whoami")


async def test_inactive_users_cannot_authenticate(dj):
    from django.contrib.sessions.backends.db import SessionStore
    from wsx.contrib.django import DjangoBackend, SessionAuth

    dj.bob.is_active = False
    await asyncio.to_thread(dj.bob.save)
    store = SessionStore()
    store["_auth_user_id"] = str(dj.bob.pk)
    store["_auth_user_backend"] = "django.contrib.auth.backends.ModelBackend"
    store["_auth_user_hash"] = dj.bob.get_session_auth_hash()
    await asyncio.to_thread(store.create)
    app = WSX(db=DjangoBackend(), secret="s", auth=[SessionAuth()], origins=["https://x"])
    async with app.test_client(scope={"headers": [(b"cookie", f"sessionid={store.session_key}".encode())]}) as c:
        assert not c.conn.authenticated


async def test_django_jwt_loads_the_user_and_rejects_inactive(dj):
    from wsx import encode_jwt
    from wsx.contrib.django import DjangoBackend, DjangoJWT

    app = WSX(db=DjangoBackend(), secret="s", auth=[DjangoJWT("jwt-secret-jwt-secret")])

    @app.on("me")
    async def me(request):
        return request.user.username

    tok = encode_jwt({"user_id": dj.alice.pk, "exp": time.time() + 60}, "jwt-secret-jwt-secret")
    async with app.test_client() as c:
        await c.call("sys.auth", token=tok)
        assert await c.call("me") == "alice"
    gone = encode_jwt({"user_id": 999999, "exp": time.time() + 60}, "jwt-secret-jwt-secret")
    async with app.test_client() as c:
        with pytest.raises(RemoteError):
            await c.call("sys.auth", token=gone)
    dj.bob.is_active = False
    await asyncio.to_thread(dj.bob.save)
    inactive = encode_jwt({"user_id": dj.bob.pk, "exp": time.time() + 60}, "jwt-secret-jwt-secret")
    async with app.test_client() as c:
        with pytest.raises(RemoteError):
            await c.call("sys.auth", token=inactive)
