# Quickstart

This builds a server with one authenticated method and calls it from Python. It needs the `server` and
`client` extras (see [Installation](installation.md)).

## 1. The server

```python
# main.py
from dataclasses import dataclass

from wsx import WSX, StaticTokenAuth, authed


@dataclass
class User:
    pk: int
    username: str


alice = User(1, "alice")
app = WSX(auth=[StaticTokenAuth({"secret-token": alice})])


@app.on("echo.say", perm=authed)
async def say(text: str, user: User):
    return {"text": text, "from": user.username}
```

What is going on:

- `WSX(...)` is the application. `auth` lists the ways a connection can prove who it is.
  `StaticTokenAuth` maps fixed tokens to users and is meant for demos and tests.
- `@app.on("echo.say")` registers a method. Clients call it by that name.
- The parameters are filled from the call: `text` comes from the client, `user` is injected because of its type.
- `perm=authed` rejects anonymous callers.

## 2. Run it

```bash
python -m wsx run main:app --reference
```

It listens on `ws://127.0.0.1:8000/`. Drop `--reference` to run behind the Rust gateway.

## 3. The client

```python
# client.py
import asyncio
from wsx import connect


async def main():
    async with connect("ws://127.0.0.1:8000/", token="secret-token") as c:
        print(await c.api.echo.say(text="hi"))


asyncio.run(main())
```

`c.api.echo.say(...)` calls the method `echo.say`.

## 4. What happens on the wire

```json
← {"event": "sys.hello", "data": {"v": 2, "auth": "required", "timeout": 20, "codecs": [...], "limits": {...}}}
→ {"id": 1, "method": "sys.auth", "params": {"token": "secret-token"}}
← {"id": 1, "result": {"authenticated": true}}
→ {"id": 2, "method": "echo.say", "params": {"text": "hi"}}
← {"id": 2, "result": {"text": "hi", "from": "alice"}}
```

Any WebSocket client can do this; no library is required.

## Next steps

- [Concepts](concepts.md) explains the model behind this.
- [Resources](resources.md) exposes database models without writing each method.
- [Testing](testing.md) calls your app without a server.
- `examples/chat` in the repository is a fuller application.
