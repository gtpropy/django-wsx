# Functions and views

## Function handlers

```python
@app.on("reports.build", perm=staff, rate="10/min", idempotent=True)
async def build(month: int, user: User):
    return {"month": month}
```

`app.on` accepts `auth`, `perm`, `rate`, `lane`, `idempotent` and `envelope`. To share options between methods,
use a group:

```python
admin = app.group("admin", perm=staff)

@admin.on("stats")            # method "admin.stats"
async def stats(): ...
```

## Parameter injection

| Annotation | Receives |
|---|---|
| `Conn`, `Request`, your user class | The connection, the request, the authenticated user |
| A model class | The instance whose key is in the parameter of that name; missing or hidden is `not_found` |
| `msgspec.Struct` or `Serializer` | The validated payload |
| `Upload` | An incoming binary stream |
| `Depends(fn)` | The result of a dependency |
| Scalars | Values from `params`, strictly typed with no coercion (`"5"` is not an `int`) |

A `Request` has `app`, `conn`, `data`, `method`, `id`, `key`, `trace`, `upload`, `user` and `auth`.

## Replies

- Return a value to send it as the result.
- `Response(data, meta=...)` adds metadata.
- `Raw(obj)` sends the object as it is.
- An **async generator** streams the reply in parts.

## Rate limits

`rate="30/min"`, or `Rate("30/min", key="user")`. Keys are `user` or `conn`; periods are `s`/`sec`, `m`/`min`,
`h` and `d`. Counters are per worker, so with several workers the effective limit is higher.

## Idempotency

A client that loses the connection cannot know whether a write happened. Mark the route `idempotent` and send a
`key` with the call; repeating it returns the first result instead of running again.

- The cache is keyed on user, method and key, lasts `idempotency_ttl` seconds (300) and holds 10000 entries.
- A duplicate that arrives while the first is running waits for the same result.
- Failures and streams are not cached.
- The cache is in memory and per worker.

## Lifecycle hooks and publishing

`app.on_connect`, `app.on_disconnect` and `app.on_error` register callbacks.
`await app.publish(topic, event, data)` pushes an event (see [Live data](live-data.md)).

## DRF-style classes

If you know Django REST framework, the same shapes are available.

```python
from wsx import APIView, Response, Router, ModelSerializer, action, authed
from wsx.viewsets import ModelViewSet

class EchoView(APIView):                       # method "echo.post"
    permission_classes = [authed]
    rate = "30/min"

    async def post(self, request, text: str):
        return Response({"echo": text})

class RoomSerializer(ModelSerializer):
    class Meta:
        model = Room
        fields = ["id", "name", "owner"]
        read_only_fields = ["owner"]

class RoomViewSet(ModelViewSet):
    model = Room
    serializer_class = RoomSerializer

    @action(detail=True)
    async def join(self, request):
        room = await self.get_object()
        return {"joined": room.pk}

router = Router()                              # also SimpleRouter, DefaultRouter
router.register("rooms", RoomViewSet)
app.include(EchoView, router)
# rooms.list / retrieve / create / update / partial_update / destroy / join
```

- **Views**: `get/post/put/patch/delete` become `<name>.<verb>`, where `<name>` is the class name without
  `View`/`APIView`, lower-cased. Options: `permission_classes`, `permission_classes_for`, `rate`, `auth`,
  `auth_for`. Available: `self.request`, `self.app`, `self.action`, `self.kwargs`.
- **Viewsets** (`wsx.viewsets`): `ViewSet`, `GenericViewSet`, `ModelViewSet`, `ReadOnlyModelViewSet`.
- **Generics** (`wsx.generics`): `GenericAPIView`, `ListAPIView`, `CreateAPIView`, `RetrieveAPIView`,
  `UpdateAPIView`, `DestroyAPIView`, `ListCreateAPIView`, `RetrieveUpdateAPIView`, `RetrieveDestroyAPIView`,
  `RetrieveUpdateDestroyAPIView`.

**Resource or viewset?** A [resource](resources.md) is the native choice and has live data built in. Viewsets
are useful when porting DRF code.
