# Troubleshooting

## Installation and startup

**`import wsx` fails or the native module is missing.** Run `maturin develop --release` in the active virtual
environment.

**The gateway is not found.** Build it with `cargo build --release -p wsx-gateway`, set `WSX_GATEWAY`, or use
`--reference`.

**`--reference` fails on import.** Install the `server` extra (uvicorn).

**Shared-memory errors on Linux.** Use `--transport uds`.

**`SessionAuth` raises `ValueError`.** Configure `origins`.

## Connecting

**Closed with 4401.** The token was wrong or expired, or `sys.auth` did not arrive within `auth_timeout`.
Send it as the first message, not in the URL.

**Refused from a browser.** The page's origin is not in `origins`.

**Closed with 1009.** A message exceeded `max_frame`. Raise it, or send large data as a
[binary stream](binary.md).

**Closed with 1008.** The client reads too slowly. Subscribe to less, or process events off the read loop.

**Closed with 1012.** A worker died. Check the server log; clients should reconnect.

## Calls

**`method_not_found`.** Run `python -m wsx inspect mod:app` to see the real names. Check that you called
`app.include(...)`.

**`not_found` for a row that exists.** It is outside the resource's `scope` for this user.

**`validation_failed` for a number sent as text.** Validation is strict; send the right JSON type.

**`rate_limited`.** Wait `retry_after` seconds.

**`server_error`.** The details are only on the server. Add an `app.on_error` hook or check the logs.

## Live data

**No events arrive.** Check that the resource has `live` set, that the client called `watch` or `sys.subscribe`,
and that the channel allows the subscription.

**Changes made by scripts or the admin are not pushed.** Use `install_live_signals()` or `wsx.publisher`
([Django](django.md)). Bulk operations that skip model signals are not seen.

**`gaps` after resume.** More events passed than the replay buffer holds. Reload the data.

**Cursors rejected after a restart.** Set a fixed `secret`.

**Rate limit or idempotency seems inconsistent.** Both are per worker.
