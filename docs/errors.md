# Errors

## Shape

```json
{"id": 3, "error": {"code": "rate_limited", "status": 429, "message": "...", "retry_after": 12}}
```

`data` and `retry_after` are optional. Match on `code`, not on `message`.

## Codes

| Code | Status | Meaning |
|---|---|---|
| `parse_error` | 400 | The message could not be decoded |
| `invalid_request` | 400 | It decoded but is not a valid message |
| `unauthenticated` | 401 | Not signed in |
| `forbidden` | 403 | Signed in but not allowed |
| `method_not_found` | 404 | No such method |
| `not_found` | 404 | No such object, or not visible to you |
| `stream_stalled` | 408 | A binary stream stopped making progress |
| `conflict` | 409 | Conflicts with the current state |
| `payload_too_large` | 413 | Too big |
| `validation_failed` | 422 | Bad input; see `data.fields` |
| `rate_limited` | 429 | Slow down; see `retry_after` |
| `server_error` | 500 | Unexpected failure |

## Raising errors

```python
from wsx import APIError, Conflict, NotFound

raise Conflict("name already taken")
raise APIError("plan limit reached", code="quota", status=402, data={"limit": 10})
```

Classes: `APIError`, `Conflict`, `Forbidden`, `Invalid` (alias `ValidationError`), `InvalidRequest`,
`MethodNotFound`, `NotFound`, `PayloadTooLarge`, `RateLimited`, `ServerError`, `Unauthenticated`,
`ValidationFailed`.

Any other exception becomes `server_error` and its details are not sent to the client. Use `app.on_error` to
log or report it.

## On the client

The Python client raises `RemoteError`:

```python
from wsx import RemoteError

try:
    await c.api.rooms.create(name="")
except RemoteError as e:
    print(e)
```

If the connection drops while a call is in flight, you get `ConnectionError` and the outcome is unknown. Repeat
it with the same [idempotency key](functions-and-views.md#idempotency).

## Close codes

| Code | Meaning |
|---|---|
| 1000 | Normal |
| 1003 | Unsupported data |
| 1008 | Slow consumer or policy violation |
| 1009 | Message too big (after decompression) |
| 1012 | Worker died; reconnect |
| 4400 | Protocol error |
| 4401 | Authentication failed |
| 4403 | Refused |
