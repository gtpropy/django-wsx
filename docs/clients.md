# Clients

## Python

Needs the `client` extra.

```python
from wsx import connect

async with connect("ws://127.0.0.1:8000/", token="secret-token") as c:
    room = await c.api.rooms.create(name="python")
```

`connect` / `Client(url, token=, origin=, headers=, reconnect=True, max_backoff=10, call_timeout=15, ssl=,
codec="json")`. Use `codec="msgpack"` for MessagePack.

| Call | Purpose |
|---|---|
| `c.api.x.y(...)`, `c.call("x.y", ...)` | Call and wait for the result |
| `notify` | Send without expecting a reply |
| `watch`, `subscribe` | Receive events; `subscribe` returns a stream with `next` and `close` |
| `events(prefix, topic=)` | Iterate incoming events |
| `query` | A [live query](live-data.md): `.items`, `.changes()`, `next_change(timeout)`, `close`, `.closed_error` |
| `upload(method, source)` | Send bytes, a path, a file object or an iterable |
| `download`, `download_to(path, method, ...)` | Receive a binary stream |

### Reconnection

The client reconnects with exponential backoff, authenticates again, resubscribes, resumes topics and restarts
live queries. Calls that were in flight fail with `ConnectionError`; repeat writes with the same key:

```python
await c.call("rooms.create", name="python", _key="create-python-1")
```

## Generated clients

```bash
python -m wsx client py main:app -o client.py
python -m wsx client ts main:app -o client.ts
```

Generated clients give you editor completion and type checking, and should be regenerated when the API
changes. Checking the generated file into version control makes API changes visible in review.

## Schema and playground

```bash
python -m wsx inspect main:app                       # list what the app exposes
python -m wsx schema main:app --format asyncapi -o api.json
python -m wsx playground --url ws://127.0.0.1:8000/  # browser console on port 8765
```

## Writing your own client

1. Open the WebSocket and wait for `sys.hello`.
2. Send `sys.auth` with the token if required.
3. Send calls with unique `id`s and match replies by `id`.
4. Treat messages with `event` as pushes.
5. On reconnect, authenticate, `sys.resume`, and restart queries.

See [Protocol](protocol.md) and, for files, [Binary streams](binary.md).
