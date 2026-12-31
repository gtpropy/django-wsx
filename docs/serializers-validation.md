# Serializers and validation

Validation is **strict**: values are not coerced. A string is not accepted where a number is expected. Clients
get a `validation_failed` error that names the offending fields.

## Three ways to validate

**Typed parameters**, for a few values:

```python
@app.on("math.add", perm=authed)
async def add(a: int, b: int):
    return a + b
```

**A struct**, for a structured payload:

```python
import msgspec

class Invite(msgspec.Struct):
    username: str
    note: str = ""

@app.on("invites.send", perm=authed)
async def send(data: Invite):
    return {"sent": data.username}
```

**A serializer**, when you need field rules, custom validation or controlled output.

## Serializers

```python
from wsx import ModelSerializer

class RoomSerializer(ModelSerializer):
    class Meta:
        model = Room
        fields = ["id", "name", "owner"]        # or "__all__"
        read_only_fields = ["owner"]

    def validate_name(self, value):
        if not value.strip():
            raise Invalid("must not be blank")
        return value
```

`Serializer(instance, data=, many=, partial=, context=)`:

- `is_valid(raise_exception=False)` is synchronous.
- `validated_data` holds the cleaned input, `data` the output representation.
- `validate_<field>(value)` checks one field; `validate(attrs)` checks fields together. Raise `Invalid`.
- Failures raise `ValidationFailed` with per-field messages; general ones are under `non_field_errors`.

## Fields

Common arguments: `required`, `default`, `read_only`, `write_only`, `source`, `allow_null`, `validators`.
Field types include `BooleanField`, `FloatField`, `DateTimeField` (ISO 8601) and `UUIDField`.

Use `write_only` for secrets that must never be sent back, and `read_only` for values only the server sets.

## In resources

Resources validate from the model and `write`; add rules with `@validate("field")`:

```python
class Rooms(Resource[Room]):
    write = ["name"]

    @validate("name")
    def check_name(self, value):
        if len(value) < 3:
            raise Invalid("too short")
        return value
```

## What the client sees

```json
{"id": 4, "error": {"code": "validation_failed", "status": 422, "message": "...",
                    "data": {"fields": {"name": ["too short"]}}}}
```
