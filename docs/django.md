# Django guide

## Install and configure

```python
# settings.py
INSTALLED_APPS = [..., "wsx.contrib.django"]      # registers `manage.py wsx`

WSX = {
    "ORIGINS": ["https://app.example.com"],        # required for cookie/session auth
    "AUTH": [
        "wsx.contrib.django.SessionAuth",          # session cookie from the handshake
        {"class": "wsx.contrib.django.DjangoJWT", "kwargs": {"secret": env("WSX_JWT_SECRET")}},
    ],
    "RESOURCES": ["chat.ws"],                      # default: every installed app's `ws` module
    "DB_LANES": 4,                                 # DB concurrency per worker (one connection per lane)
    "GATEWAY_SOCKET": "/run/wsx/gateway.sock",     # lets views/Celery call wsx.publish()
    "LINK_TOKEN": env("WSX_LINK_TOKEN"),
}
```

```bash
export WSX_LINK_TOKEN=...                          # same value for the gateway, workers and publishers
python manage.py wsx run --workers 4 --port 8000 --socket /run/wsx/gateway.sock
```

Route `/ws/` to the gateway in your reverse proxy and everything else to Django. The gateway speaks plain
`ws://`; terminate TLS in the proxy.

## Resources

See the README. A few Django-specific points:

* `fields = ["owner.name"]` makes the query `select_related("owner")` automatically; `annotate = {...}` adds
  aggregates; `prefetch = [...]` adds `prefetch_related`. A list of five rooms runs **one** query.
* `scope(self, user)` returns a `Q` applied to every query the resource builds (list, get, parent lookups,
  subscriptions). Prefer subqueries over joins when combining with `annotate`.
* **Never touch the ORM from the event loop.** Inside handlers use the lane executor:

  ```python
  from wsx.contrib.django import default_executor
  members = await default_executor().run(lambda: list(room.members.all()))
  ```

  A `SynchronousOnlyOperation` means a lazy relation or queryset was evaluated on the loop. Plain `def`
  handlers run in a thread pool and may use the ORM directly, but they do not share the lane connection budget.
* Writes done by a resource action run in a real transaction on one lane and publish their live events
  **after commit**. A failing hook rolls everything back and publishes nothing.

## Authentication

* **JWT**: send the token in the first frame (`sys.auth`); URLs are never inspected for tokens. Algorithms are
  pinned; inactive users are rejected.
* **Session cookie**: authenticated at connect time from the handshake cookie, including the session auth hash
  (changing a password invalidates sockets). `WSX(origins=[...])` is mandatory with this backend; the app refuses to
  start without it, because a cookie plus no Origin check lets any website act as your users.

## Publishing from outside wsx

```python
import wsx.contrib.django as wsxd

wsxd.publish("room:3", "ops.notice", {"text": "deploy in 5"})      # blocking, thread-safe
await wsxd.apublish("room:3", "ops.notice", {...})                 # async
```

Writes made **outside** wsx actions (admin, management commands) can be forwarded automatically:

```python
# apps.py
class ChatConfig(AppConfig):
    def ready(self):
        import wsx.contrib.django as wsxd
        wsxd.install_live_signals()
```

Signal-forwarded events contain plain attribute fields only (no `@computed`, no `online`).

## Production notes

* Total DB connections = workers × `DB_LANES`. Size your pool (or pgbouncer) accordingly.
* All workers must derive the same cursor key. `build()` derives it from `SECRET_KEY`; set `WSX["SECRET"]` to override.
* Rate limits and idempotency keys are per worker process (see docs/security.md).
