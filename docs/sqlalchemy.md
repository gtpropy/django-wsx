# SQLAlchemy backend

For standalone apps (no Django). SQLAlchemy 2.0, async engine (asyncpg, aiosqlite, ...).

```python
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship
from wsx import WSX, Resource, authed
from wsx.contrib.sqla import SQLAlchemyBackend

class Room(Base):
    __tablename__ = "room"
    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str]
    owner_id: Mapped[int] = mapped_column(ForeignKey("account.id"))
    owner: Mapped[Account] = relationship(lazy="raise")      # lazy loads cannot happen on the event loop anyway

class Rooms(Resource[Room]):
    fields = ["id", "name", "owner.name"]                    # -> joinedload(Room.owner), one query
    write = ["name"]
    stamp = {"owner": "user"}                                # written through owner_id
    perms = authed
    def scope(self, user):                                   # a SQLAlchemy boolean expression
        return or_(Room.private.is_(False), Room.owner_id == user.id)

app = WSX(db=SQLAlchemyBackend("postgresql+asyncpg://user:pw@host/db"))
app.include(Rooms)
```

* Primary keys are named `id` unless you pass `pk_name=`.
* `annotate = {"member_count": select(func.count())...scalar_subquery()}` becomes a labelled column and is set on the
  loaded object. `fields = ["owner.name"]` adds `joinedload`; set `lazy="raise"` on relationships so a forgotten
  join fails loudly in tests instead of silently querying.
* Foreign keys are written through their columns (`owner` -> `owner_id`), so objects loaded in another session never
  get attached twice.
* `await backend.run(fn)` runs `fn(session)` inside the current transaction (hooks and custom actions use it).
* `async with backend.atomic()` holds one session for the block; events are published after the commit; an
  exception rolls back and publishes nothing.
* Filters, search and ordering are allowlisted by the resource and always parameterised; `LIKE` wildcards in user
  input are escaped.
* Not supported: filtering/ordering through a relationship path (`owner.name`) and composite primary keys.

Install: `pip install "django-wsx[sqlalchemy]"`.
