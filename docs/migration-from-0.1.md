# Migrating from 0.1

0.2 is a rewrite. The wire protocol, the API and the deployment model all changed. 0.1 was alpha; there is no
compatibility layer. The old source is kept in `legacy/wsx_v1` for reference.

| 0.1 | 0.2 |
|---|---|
| `class MyView(WSView)` with `Actions`, `Parent`, `Route(...)` | `class Rooms(Resource[Room])`, or `@app.on("name")` functions, or `APIView` |
| `Serializer`, `CharField`, `IntField` | `wsx.serializers` (DRF field names, strict: no `"5"` -> `5`) or a `msgspec.Struct` parameter |
| `permission_classes = [IsAuthenticated]` | `perms = authed & (owner \| staff)` (class lists still work on `APIView`) |
| `throttle_classes`, `UserActionThrottle` | `rate = Rate("30/min")` on routes and resources; a per-connection limit is on by default |
| `self.groups.join("room")` | `await conn.subscribe("room:1")` or `await self.subscribe(room)` |
| `self.orm.filter(...)` | the backend (`DjangoBackend`) behind `Resource`; ORM calls go through DB lanes |
| `WSXHandshakeAuthMiddleware`, `WSXURLRouter` | not needed: the gateway owns the socket; run `python manage.py wsx run` |
| `?token=` in the URL | `sys.auth` frame (URL tokens are no longer read anywhere) |
| `{"id","action","data"}` / `{"id","ok","data"}` | `{"id","method","params"}` / `{"id","result"}` or `{"id","error"}` (docs/protocol.md) |
| `settings.WSX = {"HANDSHAKE_MODE": ...}` | `settings.WSX = {"ORIGINS", "AUTH", "RESOURCES", "DB_LANES", ...}` (docs/django.md) |

Client changes: rename `action` -> `method`, `data` -> `params`; read `result` instead of `data`; branch on
`error.code` (a stable string) rather than `ok`; send the token with `sys.auth`; expect `sys.hello` as the
first frame.
