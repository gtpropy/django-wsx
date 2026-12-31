# API reference

A map of the public names. Each links to the page that explains it.

## Application: `WSX`

| Member | Purpose |
|---|---|
| `include(*items)` | Add resources, views, viewsets, routers |
| `on(name, auth=, perm=, rate=, lane=, idempotent=, envelope=)` | Register a function |
| `group(prefix, **defaults)` | Shared prefix and options |
| `channel(pattern, subscribe=)` | Declare a topic clients may join |
| `publish(topic, event, data)` | Send an event |
| `on_connect`, `on_disconnect`, `on_error` | Hooks |
| `test_client(user=)` | [In-process client](testing.md) |
| `asgi()` | ASGI application |
| `schema()`, `asyncapi()` | Schema documents |

Constructor arguments are listed in [configuration](cli-and-gateway-config.md#application-settings).

## Declaring APIs

| Names | Page |
|---|---|
| `Resource`, `Cursor`, `Live`, `computed`, `validate`, `action` | [Resources](resources.md) |
| `APIView`, `Router`, `SimpleRouter`, `DefaultRouter`, `wsx.viewsets`, `wsx.generics` | [Functions and views](functions-and-views.md) |
| `Request`, `Conn`, `Depends`, `Response`, `Raw`, `Rate` | [Functions and views](functions-and-views.md) |
| `Serializer`, `ModelSerializer`, field classes | [Serializers](serializers-validation.md) |
| `Upload`, `Binary`, `MB` | [Binary streams](binary.md) |

## Security

| Names | Page |
|---|---|
| `perm`, `authed`, `anyone`, `staff`, `owner`, `Owner` | [Permissions](permissions-auth.md) |
| `JWTAuth`, `encode_jwt`, `StaticTokenAuth` | [Authentication](permissions-auth.md) |
| `wsx.contrib.django.SessionAuth`, `DjangoJWT` | [Django](django.md) |

## Errors

`APIError` and its subclasses, and `RemoteError` on the client: see [Errors](errors.md).

## Client

`connect`, `Client`: see [Clients](clients.md).

## Database and Django

| Names | Page |
|---|---|
| `SQLAlchemyBackend` | [SQLAlchemy](sqlalchemy.md) |
| `wsx.contrib.django`, `wsx.publisher`, `install_live_signals`, `default_executor` | [Django](django.md) |

## Reserved protocol methods

`sys.auth`, `sys.subscribe`, `sys.unsubscribe`, `sys.resume`, `sys.ping` (answers `"pong"`).

## Protocol limits

Batch up to 100 messages; `id` is an integer or a 1-64 character string; method names are 1-128 characters;
idempotency keys up to 128.
