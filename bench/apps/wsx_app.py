"""The benchmark app for wsx: echo (request/response) and join/announce (pub/sub fan-out)."""

from wsx import WSX, Conn

app = WSX(secret="bench-secret-bench-secret", conn_rate=None, inflight=1024)


@app.on("echo", auth=False)
async def echo(text: str):
    return text


@app.on("join", auth=False)
async def join(conn: Conn):
    await conn.subscribe("bench")
    return "ok"


@app.on("announce", auth=False)
async def announce(t: int, pad: str = ""):
    await app.publish("bench", "bench.tick", {"t": t, "pad": pad})
    return "sent"


@app.on("work", auth=False)
async def work(n: int):
    """CPU-bound: pure-Python loop (the part extra worker processes can parallelise)."""
    total = 0
    for i in range(n):
        total += i * i
    return total
