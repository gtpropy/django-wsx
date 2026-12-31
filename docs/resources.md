# Resources

A resource turns a model into a set of methods. You describe the model's exposure once and get reading,
writing, filtering, pagination, permissions and live updates.

## A first resource

```python
from wsx import Resource, Cursor, computed, validate, action, authed, owner, staff

class Rooms(Resource[Room]):
    name = "rooms"
    fields = ["id", "name", "owner.username"]
    write = ["name"]
    search = ["name"]
    filters = {"name": ["exact", "icontains"]}
    ordering = ["-id"]
    page = Cursor(size=50, max=100)
    stamp = {"owner": "user"}
    perms = authed
    perms_for = {"update": owner | staff, "delete": owner | staff}
    live = True

app.include(Rooms)
```

`Room` is a Django or SQLAlchemy model (see [Django](django.md) and [SQLAlchemy](sqlalchemy.md)).

## Options

| Option | Meaning |
|---|---|
| `name` | Method prefix (`rooms.list`) |
| `fields` | What clients see; dotted paths follow relations, `"online"` comes from presence |
| `write` | What clients may set |
| `search` | Fields matched by `search` |
| `filters` | `{"field": "exact"}` or a list of lookups |
| `order`, `ordering` | Ordering of results and what clients may order by |
| `page` | `Cursor(size=, max=)` |
| `perms`, `perms_for` | Permissions, overall and per operation (`create`, `update`, `delete`, `list`, `watch`, custom actions) |
| `rate`, `auth`, `auth_for` | Rate limit and authenticators |
| `stamp` | Server-set fields on create, e.g. `{"owner": "user"}` |
| `owner_field` | The field the `owner` permission compares (`"owner"`) |
| `live` | `True` or `Live(topic=, only=)` |
| `presence`, `channel` | Presence tracking and an attached channel |
| `idempotent` | Operations that honour idempotency keys, e.g. `["create"]` |
| `annotate`, `prefetch` | Computed columns and eager loading |
| `atomic` | Run writes in a transaction (default `True`) |

Lookups are `exact`, `in`, `isnull`, `gt`, `gte`, `lt`, `lte`, `contains`, `icontains` and `startswith`.
Only the fields and lookups you list can be used by clients.

Keep `fields` and `write` as small as the client needs. A field that is not in `write` cannot be set, which is
what protects columns such as `owner` or `is_staff`.

## Methods

Each resource `<res>` exposes these. Nested resources also take the parent key.

| Method | Params | Result |
|---|---|---|
| `<res>.list` | `filter`, `search`, `order`, `limit`, `cursor` | `{"items": [...], "next": cursor}` |
| `<res>.get` | `pk` | the object |
| `<res>.create` | the `write` fields | the object |
| `<res>.update` | `pk`, fields | the object |
| `<res>.delete` | `pk` | `{"deleted": pk}` |
| `<res>.watch` / `unwatch` | parent key | `{"topic", "seq"}` |
| `<res>.query` | `list` params without `cursor` | `{"query", "topic", "items", "order"}` |
| `<res>.unquery` | `query` | |

```json
{"id": 1, "method": "rooms.list", "params": {"filter": {"name__icontains": "py"}, "order": "-id", "limit": 20}}
```

`search` is truncated to 200 characters, `order` may be a list, and `limit` is capped at `page.max`.

## Pagination

Pagination uses a keyset **cursor**, not page numbers, so results stay stable while rows are inserted and deep
pages stay fast. Pass `next` back as `cursor`; `next` is empty on the last page. Cursors are signed. Set
`WSX(secret=...)` to a fixed value, or cursors stop working after a restart.

## Scope: which rows exist

```python
class Rooms(Resource[Room]):
    def scope(self, user):
        return Q(members=user)        # Django; with SQLAlchemy return an expression
```

The scope applies to every operation, including events and live queries. Rows outside it are `not_found`.

## Hooks

| Hook | When |
|---|---|
| `scope(user)` | Restricts rows |
| `creating(data)` | Before insert; adjust the data |
| `created`, `updating`, `updated`, `deleting`, `deleted` (`obj`) | Around writes |
| `@computed` | Adds a derived output field |
| `@validate("field")` | Validates one input field |

## Actions

Extra methods on a resource. A plain `async` method is an action; `@action` adds options.

```python
class Rooms(Resource[Room]):
    @action(rate="10/min", perm=owner, idempotent=True)
    async def invite(self, room: Room, username: str): ...

    async def typing(self, room: Room):          # rooms.typing
        await self.emit(room, "typing")          # ephemeral, not sent back to the sender
```

`@action` accepts `rate`, `auth`, `perm`, `name`, `idempotent` and `changes`. The `room` parameter is looked
up by primary key within the scope. Inside methods you have `self.subscribe(obj)`, `self.unsubscribe(obj)`,
`self.emit(obj, event, **data)` and `self.project(obj)` (the client-visible representation).

## Nested resources

```python
class Messages(Resource[Message], parent=Rooms):
    fields = ["id", "text", "author.username"]
    write = ["text"]
    stamp = {"author": "user"}
    live = Live(topic="room:{room}")
```

Calls take the parent key, so access to the parent is checked before the child is touched. `parent_key` and
`parent_field` override the parameter name and the foreign key.

## When not to use a resource

If an operation is not "work on rows of this model", write a [function or view](functions-and-views.md).
