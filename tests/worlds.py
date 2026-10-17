"""The same chat suite runs against both storage backends: a 'world' supplies app + users."""

from __future__ import annotations

import os
import tempfile

from wsx import WSX, StaticTokenAuth


class MemoryWorld:
    kind = "memory"

    def __init__(self):
        from chat_memory import ALICE, BOB, ROOT

        self.alice, self.bob, self.root = ALICE, BOB, ROOT

    def make(self, **kw) -> WSX:
        from chat_memory import make_app

        return make_app(**kw)

    def close(self):
        pass


_django_ready = False


def setup_django():
    global _django_ready
    if _django_ready:
        return
    import django
    from django.conf import settings
    from django.core.management import call_command

    db = os.path.join(tempfile.mkdtemp(prefix="wsxdj"), "db.sqlite3")
    settings.configure(
        DEBUG=False,
        SECRET_KEY="x" * 50,
        USE_TZ=True,
        INSTALLED_APPS=[
            "django.contrib.auth", "django.contrib.contenttypes", "django.contrib.sessions", "django_chat",
        ],
        SESSION_ENGINE="django.contrib.sessions.backends.db",
        DATABASES={"default": {"ENGINE": "django.db.backends.sqlite3", "NAME": db, "OPTIONS": {"timeout": 30}}},
        WSX={"DB_LANES": 4},
        DEFAULT_AUTO_FIELD="django.db.models.BigAutoField",
    )
    django.setup()
    call_command("migrate", run_syncdb=True, verbosity=0)
    _django_ready = True


class DjangoWorld:
    kind = "django"

    def __init__(self):
        setup_django()
        from django.contrib.auth import get_user_model
        from django_chat.models import Message, Room

        Message.objects.all().delete()
        Room.objects.all().delete()
        U = get_user_model()
        U.objects.all().delete()
        self.alice = U.objects.create_user("alice")
        self.bob = U.objects.create_user("bob")
        self.root = U.objects.create_user("root", is_staff=True)
        self._executors = []

    def make(self, **kw) -> WSX:
        from django_chat.ws import Messages, Rooms
        from wsx.contrib.django import DjangoBackend

        app = WSX(
            db=DjangoBackend(),  # shares the default executor with the example's own run() helper
            secret="test-secret",
            auth=[StaticTokenAuth({"t-alice": self.alice})],
            **kw,
        )
        app.include(Rooms, Messages)
        return app

    def close(self):
        pass


class SqlaWorld:
    kind = "sqlalchemy"

    def __init__(self):
        import sqla_chat as m
        import sqlalchemy as sa
        from sqlalchemy.orm import Session

        self.path = os.path.join(tempfile.mkdtemp(prefix="wsxsa"), "db.sqlite3")
        sync = sa.create_engine(f"sqlite:///{self.path}")
        m.Base.metadata.create_all(sync)
        with Session(sync, expire_on_commit=False) as s:
            self.alice, self.bob, self.root = (
                m.Account(username="alice"), m.Account(username="bob"), m.Account(username="root", is_staff=True)
            )
            s.add_all([self.alice, self.bob, self.root])
            s.commit()
            s.expunge_all()
        sync.dispose()

    def make(self, **kw) -> WSX:
        import sqla_chat as m
        from sqlalchemy.pool import NullPool
        from wsx.contrib.sqla import SQLAlchemyBackend

        backend = SQLAlchemyBackend(f"sqlite+aiosqlite:///{self.path}", poolclass=NullPool)
        app = WSX(db=backend, secret="test-secret", auth=[StaticTokenAuth({"t-alice": self.alice})], **kw)
        app.include(m.Rooms, m.Messages)
        return app

    def close(self):
        pass
