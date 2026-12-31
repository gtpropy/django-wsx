# Permissions and authentication

Authentication establishes **who** is connected. Permissions decide **what** they may do.

## Authenticators

| Authenticator | Use |
|---|---|
| `JWTAuth(secret, algorithms, issuer, audience, leeway)` | JWTs with pinned algorithms; `encode_jwt` creates them |
| `StaticTokenAuth({token: user})` | Tests and demos |
| `wsx.contrib.django.SessionAuth` | Django session cookie (requires `origins`) |
| `wsx.contrib.django.DjangoJWT` | JWT mapped to Django users |

```python
app = WSX(auth=[JWTAuth(secret, algorithms=["HS256"])])
```

Authenticators are tried from the `auth` list. To write your own, implement
`async authenticate(token, scope)` returning `(user, auth)` or `None`.

## The handshake

```json
← {"event": "sys.hello", "data": {"v": 2, "auth": "required", "timeout": 20, "codecs": [...], "limits": {...}}}
→ {"id": 1, "method": "sys.auth", "params": {"token": "..."}}
← {"id": 1, "result": {"authenticated": true}}
```

The token is sent in the first message and never in the URL. A connection has `auth_timeout` seconds (20) and
`max_auth_attempts` tries (3); failure closes it with code 4401.

## Origins and cookies

Browsers attach cookies to WebSocket requests from any site. Cookie-based authentication is therefore only safe
with an origin allow-list, which is why `SessionAuth` refuses to start without `origins`:

```python
app = WSX(auth=[SessionAuth()], origins=["https://app.example.com"])
```

`require_origin=True` also rejects clients that send no `Origin` header (non-browser clients).

## Permissions

Built in: `authed`, `anyone`, `staff`, `owner`, `Owner("field")`. Combine with `&`, `|`, `~`.

```python
from wsx import perm, authed, staff, owner

@perm
async def member(request, room: Room) -> bool:    # parameters are injected; errors deny
    return await is_member(room, request.user)

class Messages(Resource[Message]):
    perms = authed & member
    perms_for = {"delete": owner | staff}
```

`perms` applies to every operation; `perms_for` overrides it per operation. On functions use `perm=`.

For DRF-style classes, a permission class implements `check(request, ctx)` and
`check_object(request, ctx, obj)`, and is listed in `permission_classes`.

## Permissions or scope?

- **Scope** (`scope(user)` on a [resource](resources.md)) hides rows. Hidden rows look nonexistent.
- **Permissions** refuse actions on rows the user can see, with `forbidden`.

Prefer scope for tenancy and privacy: it cannot reveal that something exists, and it covers live data too.

## Common mistakes

- Using `anyone` on a resource to "get it working" and leaving it there.
- Checking ownership inside a handler but forgetting it in `list`; put it in `scope`.
- Putting server-controlled columns in `write`; use `stamp` instead.

See also [Security](security.md).
