"""Two-process live-query test app: SQLAlchemy on a shared SQLite file (path in $WSX_TEST_DB)."""

import os

from sqla_chat import Account, Messages, Rooms
from sqlalchemy.pool import NullPool
from wsx import WSX, Conn
from wsx.contrib.sqla import SQLAlchemyBackend

backend = SQLAlchemyBackend(f"sqlite+aiosqlite:///{os.environ['WSX_TEST_DB']}", poolclass=NullPool)


class IdAuth:
    """Token "7" authenticates account 7 (enough for a test)."""

    async def authenticate(self, token, scope):
        async def load(s):
            return await s.get(Account, int(token)) if token.isdigit() else None

        user = await backend.run(load)
        return (user, token) if user else None


app = WSX(db=backend, secret="supervised-sqla-secret", auth=[IdAuth()])
app.include(Rooms, Messages)


@app.on("pid", auth=False)
async def pid(conn: Conn):
    return os.getpid()
