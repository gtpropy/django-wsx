# Binary streams

Move files, images and audio as raw WebSocket binary frames: no base64 (+33%), no JSON parsing, bounded memory.
Wire format and flow control: [protocol.md](protocol.md#binary-streams).

## Server

```python
from collections.abc import AsyncIterator
from wsx import MB, WSX, Binary, Upload, User

app = WSX(max_frame=256 * 1024)          # also pass --max-frame to the gateway (`wsx run` does it for you)

@app.on("files.put")
async def put(upload_id: str, data: Upload = Upload(max=100 * MB)) -> dict:
    # `async for chunk in data`, `await data.read()` (bounded by max) or `await data.save(path)`
    n = await data.save(f"/srv/uploads/{safe_name(upload_id)}")     # never use client text as a path
    return {"bytes": n}

@app.on("files.get")
async def get(upload_id: str) -> AsyncIterator[bytes]:          # the annotation tells clients/schema it streams bytes
    with open(path_for(upload_id), "rb") as f:
        while chunk := await asyncio.to_thread(f.read, 64 * 1024):
            yield chunk

@app.on("avatar")
async def avatar(user: User) -> Binary:                          # small payloads: return Binary(bytes)
    return Binary(render_png(user))
```

* `Upload(max=..., idle=...)` as the default value sets the byte limit (`payload_too_large`) and how long a silent
  sender is tolerated (`stream_stalled`). Metadata travels in the call's normal `params`.
* Handlers need the call to have an **integer id**; `Upload` handlers refuse anything else with a clear error.
* In Django, run blocking ORM/file code through the lane executor as usual (`data.save` already writes in a thread).
* `WSX(binary_window=1 MiB, binary_chunk=64 KiB, binary_stall=30)` tune flow control.

## Python client

```python
async with wsx.connect(url, token=jwt) as c:
    await c.upload("files.put", "/tmp/video.mp4", upload_id="v1")      # path, bytes, file object, (async) iterable
    async for chunk in c.download("files.get", upload_id="v1"):         # acks as it goes; break cancels the call
        out.write(chunk)
    await c.download_to("/tmp/copy.mp4", "files.get", upload_id="v1")
```

## TypeScript client (generated)

```ts
await client.api.files.put({ upload_id: "v1" }, file);                  // Blob/File, Uint8Array, ReadableStream, iterables
for await (const piece of client.api.files.get({ upload_id: "v1" })) out.push(piece);
```

Methods are typed from the schema (`binary: "upload" | "download"`); un-annotated generator handlers that yield
`bytes` still work, they just appear as plain calls in generated clients.

## Testing without sockets

```python
async with app.test_client() as c:
    r = await c.upload("files.put", b"data", upload_id="t")
    parts = [p async for p in c.download("files.get", upload_id="t", window=64 * 1024)]
```

## Raw clients

Send the call as JSON, then binary messages `0xC1 | flags | u32 call id | payload` (last one with flags=1), and
stay under the `window` the `sys.hello` frame advertises by waiting for `{"ack": id, "n": consumed}` frames.
