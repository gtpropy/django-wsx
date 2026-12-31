# Testing

`app.test_client` talks to your application in process, with no server or network. Calls still go through
routing, validation, permissions and encoding.

```python
async def test_create_room():
    async with app.test_client(user=alice) as c:
        room = await c.rooms.create(name="python")
        assert room["name"] == "python"
```

(Async tests need an async test runner such as `pytest-asyncio`.)

`user=` signs you in directly, so authentication does not need to be set up for each test. Use a second client
with another user to check that permissions and scope actually refuse.

| Method | Purpose |
|---|---|
| `c.<res>.<method>()`, `call(method, _key=...)` | Call |
| `batch((method, params), ...)` | Send several at once |
| `notify` | Notification |
| `upload`, `download` | Binary |
| `next_event(prefix, timeout=)` | Wait for an event |
| `no_event` | Assert that nothing arrives |
| `next_frame`, `send_raw` | Low-level protocol tests |

## Testing events

```python
async with app.test_client(user=alice) as a, app.test_client(user=bob) as b:
    await b.rooms.watch()
    await a.rooms.create(name="x")
    await b.next_event("rooms.created", timeout=1)
```

## What to test

- Every permission with both an allowed and a refused user.
- That rows outside a user's scope are `not_found` and produce no events.
- Invalid input, not only valid input.
- That repeating a call with the same key does not write twice.
