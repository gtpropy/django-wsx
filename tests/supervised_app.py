"""A stateless app for supervisor tests (nothing here may depend on per-process state)."""

import os

from wsx import WSX, Conn

app = WSX(secret="supervised-test-secret")
app.channel("news", subscribe=lambda req, v: True)


@app.on("pid", auth=False)
async def pid():
    return os.getpid()


@app.on("join", auth=False)
async def join(conn: Conn):
    await conn.subscribe("news")
    return "joined"


@app.on("announce", auth=False)
async def announce(text: str):
    await app.publish("news", "news.item", {"text": text, "from_pid": os.getpid()})
    return "sent"


@app.on("presence", auth=False)
async def presence():
    return await app.pubsub.count("news")
