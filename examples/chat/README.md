# Chat example: Django + DRF + wsx

A working chat app. **DRF** serves the HTTP API (sign-up, login, rooms, message history). **wsx** serves the
realtime half (live room list, live messages, typing, presence). Both use the same Django session cookie, the
same models and the same business rules (`chat/rules.py`).

```
manage.py, config/    the Django project: settings, urls (admin + chat), wsgi.py, asgi.py
chat/models.py        Room, Message (plain Django)
chat/rules.py         visibility + validation, written once, used by both halves
chat/serializers.py   DRF serializers
chat/views.py         DRF viewsets/views: rooms CRUD, join/leave, messages, register/login/logout
chat/ws.py            wsx resources: Rooms (live query + presence), Messages (live, typing), same rules
chat/apps.py          forwards writes made through DRF/admin/shell to the gateway so sockets see them live
chat/admin.py         admin site; edits made there reach open chat sockets live
chat/tests.py         `python manage.py test` (DRF API + shared rules)
chat/templates/chat/index.html   the whole browser client (no build step)
```

The project was written by hand (not scaffolded with `startproject`/`startapp`), then checked against the
scaffold so it has the same files.

**Where is the WebSocket URL?** `ws://localhost:8001/ws/`. It is *not* a Django view: the wsx gateway is a
separate process that owns the sockets. Django declares the path (`WSX["PATH"] = "/ws/"` in settings, and
`path("ws/", ...)` in `chat/urls.py` for reverse proxies and as documentation); the gateway answers 404 for
upgrades anywhere else. In production, route `/ws/` to the gateway and everything else to Django.

## Run it

```bash
pip install -e ../..                 # django-wsx from this repo, plus: pip install django djangorestframework
cargo build --release -p wsx-gateway # once, from the repo root
python manage.py migrate
python manage.py createsuperuser           # optional: /admin/
python manage.py wsx run --port 8001 --workers 2    # gateway + worker processes (realtime)
python manage.py runserver 8000                     # Django + DRF (HTTP)
```

Open <http://localhost:8000>, register two users in two browsers (or one normal + one private window), create a
room and talk. Open the room list in both: new rooms, member counts and presence update without refreshing.

## Both halves, one room

```bash
# register with curl (cookie jar + CSRF), create a room, then post through the DRF API:
curl -c jar -s localhost:8000/api/me/ >/dev/null
TOKEN=$(awk '/csrftoken/{print $7}' jar)
curl -b jar -c jar -H "X-CSRFToken: $TOKEN" -H "Referer: http://localhost:8000/" -H 'Content-Type: application/json' \
     -d '{"username":"carol","password":"correct horse 42"}' localhost:8000/api/register/
TOKEN=$(awk '/csrftoken/{print $7}' jar)
curl -b jar -H "X-CSRFToken: $TOKEN" -H "Referer: http://localhost:8000/" -H 'Content-Type: application/json' \
     -d '{"name":"lobby"}' localhost:8000/api/rooms/
curl -b jar -H "X-CSRFToken: $TOKEN" -H "Referer: http://localhost:8000/" -H 'Content-Type: application/json' \
     -d '{"text":"hello from curl"}' localhost:8000/api/rooms/1/messages/
```

The message shows up in every open browser in that room: the DRF write is forwarded to the gateway by
`wsx.contrib.django.install_live_signals()` (installed in `chat/apps.py`).

## How the pieces talk

* Browser -> `http://localhost:8000` (Django): pages and the DRF API. Login sets the session cookie.
* Browser -> `ws://localhost:8001` (wsx gateway): the cookie rides the handshake, `SessionAuth` loads the
  user, and `WSX["ORIGINS"]` stops other sites from using it.
* Django -> gateway over the unix socket in `WSX["GATEWAY_SOCKET"]` (token: `WSX["LINK_TOKEN"]`) to publish.
  `manage.py wsx run` reads the same settings, so they always agree. Change the dev defaults in production.
* In production, put both behind one hostname (proxy `/ws/` to the gateway) and terminate TLS there. For ASGI
  deployments `config/asgi.py` serves the Django half; the gateway still runs separately.

The wire format is plain JSON-RPC, e.g. `{"id": 1, "method": "messages.create", "params": {"room": 1, "text": "hi"}}`.
`DJANGO_SETTINGS_MODULE=config.settings python -m wsx inspect wsx.contrib.django:build` lists every method. The HTTP and socket APIs are covered by
`tests/test_example_chat.py`.

## Limits of this example

* SQLite keeps it dependency-free; use PostgreSQL for real traffic.
* The browser page was written without a component framework and has not been tested across browsers.
* Dev defaults for `SECRET_KEY` and the link token are in `config/settings.py`; override via environment.
