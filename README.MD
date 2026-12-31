# wsx

DRF-style realtime for Python. Declare a resource once and get CRUD, permissions, live updates, pagination,
presence and typing indicators over WebSocket. Runs **standalone** or **inside Django**, behind a **Rust
gateway** that owns the sockets so Python only runs your handlers.

> **Status: 0.2 alpha, unreleased.** Everything below marked ✅ is implemented and covered by tests; see
> [Not implemented yet](#not-implemented-yet) for what the design discussed but the code does not do.

```python
# chat/ws.py
from django.db.models import Count, Q
from wsx import Resource, Cursor, Live, Rate, User, authed, owner, staff, validate, Invalid
from .models import Room, Message

class Rooms(Resource[Room]):
    fields    = ["id", "name", "private", "owner.name", "member_count", "online"]
    write     = ["name", "private"]
    search    = ["name"]
    order     = "-id"
    page      = Cursor(30)
    stamp     = {"owner": "user"}                       # owner = the current user on create
    perms     = authed
    perms_for = {"update": owner | staff, "delete": owner | staff}
    annotate  = {"member_count": Count("members", distinct=True)}
    presence  = True                                    # `online` = live subscriber count
    live      = True                                    # rooms.created/updated/deleted events

    def scope(self, user):                              # row-level visibility, applied everywhere
        return Q(private=False) | Q(owner_id=user.pk) | Q(members=user)

    async def join(self, room: Room, user: User):       # a plain method is an action: rooms.join
        ...
        await self.subscribe(room)
        return {"joined": room.pk}

class Messages(Resource[Message], parent=Rooms):        # every action takes `room`, scoped by Rooms
    fields     = ["id", "author.name", "text", "created"]
    write      = ["text"]
    stamp      = {"author": "user"}
    owner_field = "author"
    perms_for  = {"update": owner, "delete": owner | staff}
    rate       = Rate("120/min")
    idempotent = ["create"]                             # retried sends never double-post
    live       = Live(topic="room:{room}")

    @validate("text")
    def clean(self, value: str) -> str:
        if not 1 <= len(value.strip()) <= 2000:
            raise Invalid("1-2000 characters")
        return value.strip()
```

```bash
python manage.py wsx run --workers 4            # Rust gateway + 4 Python worker processes
```

```json
→ {"id": 7, "method": "messages.create", "params": {"room": 3, "text": "hello"}}
← {"id": 7, "result": {"id": 91, "author": {"name": "alice"}, "text": "hello", "created": "..."}}
← {"event": "messages.created", "topic": "room:3", "seq": 1042, "data": {"id": 91, ...}}   (to every subscriber)
```

## What you get

* ✅ **`Resource[Model]`**: list/get/create/update/delete, `watch`, custom actions as plain methods, objects injected by type
  (`room: Room`), permission algebra (`authed & (owner | staff)`), row `scope`, allowlisted `filters`/`search`/`order`,
  signed keyset cursors, `@validate`, `@computed`, hooks, `stamp`, `parent=` nesting, idempotency keys.
* ✅ **Also available**: `@app.on("method")` functions with typed-parameter injection (`msgspec.Struct`, `Depends`),
  `APIView` with `get/post/...`, `Response(data, meta=...)`, `Raw(...)` for any frame shape, `envelope=False`, streaming
  handlers (`async def` generators), batches, cancellation.
* ✅ **Binary streams**: `Upload` parameters and `bytes`-yielding generators move files, audio and images as raw
  WebSocket binary frames (no base64), flow-controlled by acks, same frames on JSON and MessagePack connections, with
  Python and TypeScript clients (`await c.upload("files.put", path)`, `for await (const b of c.api.files.get(...))`);
  guide: [docs/binary.md](docs/binary.md).
  About 4x the upload and 2.6x the download throughput of base64-in-JSON ([docs/benchmarks.md](docs/benchmarks.md)).
* ✅ **Live queries**: `rooms.query` returns a snapshot, then diffs (added/updated/removed/order) as rows enter, change or
  leave a filtered window, re-checked against the user's permissions and scope on every refresh, across workers.
* ✅ **Realtime**: topics with gateway-assigned sequence numbers, `sys.resume` replay, ephemeral events (`emit`),
  presence counts, `wsx.publish(...)` from any process, signal-forwarded events for writes made outside wsx.
* ✅ **Django**: ORM backend with real transactions across `await`s, no N+1 on declared fields, session-cookie and JWT
  auth, `manage.py wsx run`, settings-driven setup ([docs/django.md](docs/django.md)).
* ✅ **Standalone**: no Django needed; an in-memory backend for tests and demos, and a SQLAlchemy 2.0 async backend ([docs/sqlalchemy.md](docs/sqlalchemy.md)).
* ✅ **Threaded workers**: `--threads T` runs T workers per process; on free-threaded Python they run in parallel (3.0x with 4 threads, one process).
* ✅ **Multi-host**: gateways form a mesh (`--node/--cluster`); each topic's home node sequences it, every node serves resume.
* ✅ **Security by default**: strict types, Origin allowlist, size/rate/queue limits, pinned JWT algorithms, tokens never
  in URLs, hostile-peer tested links ([docs/security.md](docs/security.md)).

## Architecture in one paragraph

A Rust **gateway** accepts WebSockets, enforces limits, keeps the topic registry and fans events out. N Python
**worker** processes run your app and talk to it over shared-memory rings (or a Unix socket). Handlers scale with
cores; broadcast cost does not depend on worker count; Python never touches a raw socket
([docs/architecture.md](docs/architecture.md), [docs/protocol.md](docs/protocol.md)).

## Install

```bash
pip install django-wsx           # not yet published; build from source below
```

From source (needs a Rust toolchain):

```bash
uv venv && uv pip install maturin
maturin develop --release                    # builds wsx._core
cargo build --release -p wsx-gateway         # the gateway binary (found via PATH, WSX_GATEWAY, or target/)
python -m wsx run myproject.ws:app --workers 4
```

Single process, no Rust, for development: `python -m wsx run myproject.ws:app --reference` (needs `uvicorn`).

## Performance

Measured, not promised: [docs/benchmarks.md](docs/benchmarks.md). On one 8-core laptop (load generator and servers sharing
the cores), against Django Channels with its in-memory layer: ~2.5x the request/response throughput on a single
Python process and 4-6x with the Rust gateway; fan-out to 1000 subscribers at ~6 ms median latency with every
message delivered (the pure-Python gateway: 180 ms; Channels' in-memory layer dropped 95% of messages); and 4 worker
processes do 2.2x the work of one on CPU-bound handlers. The page also lists what was *not* measured.

## Compression

`wsx run app --compress` (gateway flag `--compress`) negotiates `permessage-deflate` with clients that offer it.
Off by default. Each message is compressed on its own (no context takeover), at level 1; `--compress-level 1..9`
and `--compress-context-takeover` change that. Limits apply to the **decompressed** size, so a small frame that
inflates past `--max-frame` closes the connection with 1009. See [docs/security.md](docs/security.md) before
enabling it for secrets.

## Not implemented yet

Discussed in the design, absent from the code (so please do not rely on them):

* Linux-only hardening (memfd sealing) was written on macOS and is untested on Linux.

## Example app

[examples/chat](examples/chat): a complete chat app with Django REST Framework for the HTTP API and wsx for the
realtime half (shared session cookie, shared rules, live room list, presence, typing). Covered by
`tests/test_example_chat.py`.

## Develop

```bash
cargo test --workspace                         # Rust (gateway, core, ring)
pytest                                         # Python: unit, property, E2E over 3 gateways, Django, supervisor
cargo +nightly miri test -p wsx-core           # undefined-behaviour check
cargo +nightly fuzz run ring_consumer          # fuzz targets live in fuzz/fuzz_targets
python bench/run.py                            # benchmark matrix
```

Migrating from 0.1: [docs/migration-from-0.1.md](docs/migration-from-0.1.md). License: Apache-2.0.
