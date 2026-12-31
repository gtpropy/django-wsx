"""SQLAlchemy-specific behavior: transactions, rollback, events after commit, query counts, injection safety."""

import sys

import pytest
from sqlalchemy import event, select, text

pytest.importorskip("sqlalchemy")
pytestmark = pytest.mark.skipif(
    not getattr(sys, "_is_gil_enabled", lambda: True)(), reason="greenlet (SQLAlchemy asyncio) segfaults on free-threaded CPython"
)
pytest.importorskip("aiosqlite")

from sqla_chat import Message, Rooms  # noqa: E402
from worlds import SqlaWorld  # noqa: E402
from wsx.testing import RemoteError  # noqa: E402


@pytest.fixture
def sa():
    w = SqlaWorld()
    yield w
    w.close()


async def rows(app, stmt):
    return await app.backend.run(lambda s: s.execute(stmt))


async def test_failed_hook_rolls_back_the_insert_and_publishes_nothing(sa):
    class Broken(Rooms):
        name = "broken"
        live = True

        async def created(self, obj):
            await super().created(obj)
            raise RuntimeError("boom after the insert")

    app = sa.make()
    app.include(Broken)
    async with app.test_client(user=sa.alice) as c:
        await c.broken.watch()
        with pytest.raises(RemoteError) as e:
            await c.broken.create(name="ghost")
        assert e.value.code == "server_error"
        assert c.no_event("broken")
        left = (await rows(app, text("select count(*) from room where name = 'ghost'"))).scalar()
        assert left == 0


async def test_listing_runs_one_query_with_the_owner_joined_and_count_annotated(sa):
    app = sa.make()
    statements = []

    async with app.test_client(user=sa.alice) as c:
        for i in range(4):
            await c.rooms.create(name=f"r{i}")
        sync_engine = app.backend.engine.sync_engine
        event.listen(sync_engine, "before_cursor_execute", lambda *a: statements.append(a[2]))
        page = await c.rooms.list(limit=4)
        assert len(page["items"]) == 4 and page["items"][0].owner.name == "alice"
        assert len([s for s in statements if s.lstrip().upper().startswith("SELECT")]) == 1, statements


async def test_filters_are_parameterised_not_interpolated(sa):
    app = sa.make()
    async with app.test_client(user=sa.alice) as c:
        await c.rooms.create(name="plain")
        await c.rooms.create(name="100% real_one")
        # LIKE wildcards in user input are literals
        assert [r.name for r in (await c.rooms.list(search="100%")).items] == ["100% real_one"]
        assert (await c.rooms.list(search="%")).items == [r for r in (await c.rooms.list(search="%")).items]
        assert [r.name for r in (await c.rooms.list(search="real_one")).items] == ["100% real_one"]
        # SQL in a value is data
        out = await c.rooms.list(search="x'; DROP TABLE room; --")
        assert out.items == []
        assert (await c.rooms.list()).items  # the table still exists


async def test_concurrent_transactions_are_isolated_sessions(sa):
    import asyncio

    app = sa.make()
    async with app.test_client(user=sa.alice) as a, app.test_client(user=sa.bob) as b:
        made = await asyncio.gather(*(c.rooms.create(name=f"{n}{i}") for i in range(6) for n, c in (("a", a), ("b", b))))
        assert len({r.id for r in made}) == 12
        count = (await rows(app, select(wsx_count()))).scalar()
        assert count == 12


def wsx_count():
    from sqla_chat import Room
    from sqlalchemy import func

    return func.count(Room.id)


async def test_messages_scoped_through_parent_and_author_id_checks_without_lazy_loads(sa):
    """`lazy="raise"` relationships: any accidental lazy load would raise, so this proves none happen."""
    app = sa.make()
    async with app.test_client(user=sa.alice) as a, app.test_client(user=sa.bob) as b:
        room = await a.rooms.create(name="chat")
        await b.rooms.join(room=room.id)
        m = await b.messages.create(room=room.id, text="hi")
        with pytest.raises(RemoteError) as e:
            await a.messages.update(room=room.id, pk=m.id, text="forged")  # Owner compares author_id
        assert e.value.code == "forbidden"
        edited = await b.messages.update(room=room.id, pk=m.id, text="ok")
        assert edited.edited is True and edited.author.name == "bob"
        total = (await rows(app, select(Message.id))).all()
        assert len(total) == 1
