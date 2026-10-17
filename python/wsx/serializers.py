"""DRF-shaped serializers. Strict by default: no implicit type coercion."""

from __future__ import annotations

import datetime as _dt
import uuid as _uuid
from collections.abc import Callable, Iterable
from typing import Any

from ._paths import get_path
from .db import cursor_val, is_model_instance
from .errors import Invalid, ValidationFailed

_MISSING: Any = object()


class Field:
    default_error = "Invalid value."

    def __init__(
        self,
        *,
        required: bool | None = None,
        default: Any = _MISSING,
        read_only: bool = False,
        write_only: bool = False,
        source: str | None = None,
        allow_null: bool = False,
        validators: Iterable[Callable[[Any], Any]] = (),
    ) -> None:
        if required is None:
            required = default is _MISSING and not read_only
        self.required = required
        self.default = default
        self.read_only = read_only
        self.write_only = write_only
        self.source = source
        self.allow_null = allow_null
        self.validators = list(validators)
        self.name = ""

    def bind(self, name: str) -> None:
        self.name = name

    # ---- output ----
    def get_attribute(self, instance: Any) -> Any:
        return get_path(instance, self.source or self.name)

    def to_representation(self, value: Any) -> Any:
        return value

    # ---- input ----
    def to_internal_value(self, data: Any) -> Any:
        return data

    def run_validation(self, data: Any) -> Any:
        if data is None:
            if self.allow_null:
                return None
            raise Invalid("This field may not be null.")
        value = self.to_internal_value(data)
        for v in self.validators:
            v(value)
        return value


class CharField(Field):
    def __init__(
        self,
        *,
        max_length: int | None = None,
        min_length: int | None = None,
        allow_blank: bool = False,
        trim: bool = True,
        **kw: Any,
    ) -> None:
        super().__init__(**kw)
        self.max_length, self.min_length = max_length, min_length
        self.allow_blank, self.trim = allow_blank, trim

    def to_internal_value(self, data: Any) -> str:
        if not isinstance(data, str):
            raise Invalid("Not a valid string.")
        if self.trim:
            data = data.strip()
        if not data and not self.allow_blank:
            raise Invalid("This field may not be blank.")
        if self.max_length is not None and len(data) > self.max_length:
            raise Invalid(f"Ensure this field has no more than {self.max_length} characters.")
        if self.min_length is not None and len(data) < self.min_length:
            raise Invalid(f"Ensure this field has at least {self.min_length} characters.")
        return data


class IntegerField(Field):
    def __init__(self, *, min_value: int | None = None, max_value: int | None = None, **kw: Any):
        super().__init__(**kw)
        self.min_value, self.max_value = min_value, max_value

    def to_internal_value(self, data: Any) -> int:
        if isinstance(data, bool) or not isinstance(data, int):
            raise Invalid("A valid integer is required.")
        if self.min_value is not None and data < self.min_value:
            raise Invalid(f"Ensure this value is greater than or equal to {self.min_value}.")
        if self.max_value is not None and data > self.max_value:
            raise Invalid(f"Ensure this value is less than or equal to {self.max_value}.")
        return data


class FloatField(Field):
    def to_internal_value(self, data: Any) -> float:
        if isinstance(data, bool) or not isinstance(data, (int, float)):
            raise Invalid("A valid number is required.")
        return float(data)


class BooleanField(Field):
    def to_internal_value(self, data: Any) -> bool:
        if not isinstance(data, bool):
            raise Invalid("Must be a valid boolean.")
        return data


class DateTimeField(Field):
    def to_internal_value(self, data: Any) -> _dt.datetime:
        if isinstance(data, _dt.datetime):
            return data
        if not isinstance(data, str):
            raise Invalid("Datetime has wrong format.")
        try:
            return _dt.datetime.fromisoformat(data)
        except ValueError:
            raise Invalid("Datetime has wrong format. Use ISO 8601.") from None

    def to_representation(self, value: Any) -> Any:
        return value.isoformat() if isinstance(value, _dt.datetime) else value


class UUIDField(Field):
    def to_internal_value(self, data: Any) -> _uuid.UUID:
        if isinstance(data, _uuid.UUID):
            return data
        try:
            return _uuid.UUID(str(data))
        except ValueError:
            raise Invalid("Must be a valid UUID.") from None

    def to_representation(self, value: Any) -> Any:
        return str(value)


class ChoiceField(Field):
    def __init__(self, choices: Iterable[Any], **kw: Any) -> None:
        super().__init__(**kw)
        self.choices = list(choices)

    def to_internal_value(self, data: Any) -> Any:
        if data not in self.choices:
            raise Invalid(f"{data!r} is not a valid choice.")
        return data


class ListField(Field):
    def __init__(self, child: Field | None = None, *, max_items: int = 1000, **kw: Any) -> None:
        super().__init__(**kw)
        self.child = child
        self.max_items = max_items

    def to_internal_value(self, data: Any) -> list[Any]:
        if not isinstance(data, list):
            raise Invalid("Expected a list.")
        if len(data) > self.max_items:
            raise Invalid(f"Ensure this list has no more than {self.max_items} items.")
        if self.child is None:
            return data
        return [self.child.run_validation(i) for i in data]

    def to_representation(self, value: Any) -> Any:
        if self.child is None or value is None:
            return value
        return [self.child.to_representation(i) for i in value]


class DictField(Field):
    def to_internal_value(self, data: Any) -> dict[str, Any]:
        if not isinstance(data, dict):
            raise Invalid("Expected an object.")
        return data


class ReadOnlyField(Field):
    def __init__(self, **kw: Any) -> None:
        kw["read_only"] = True
        super().__init__(**kw)


class StringRelatedField(ReadOnlyField):
    def to_representation(self, value: Any) -> Any:
        return None if value is None else str(value)


class SerializerMethodField(ReadOnlyField):
    def __init__(self, method_name: str | None = None, **kw: Any) -> None:
        super().__init__(**kw)
        self.method_name = method_name
        self.parent: Serializer | None = None

    def get_attribute(self, instance: Any) -> Any:
        assert self.parent is not None
        return getattr(self.parent, self.method_name or f"get_{self.name}")(instance)


class SerializerMeta(type):
    def __new__(mcs, name: str, bases: tuple[type, ...], ns: dict[str, Any]):
        declared: dict[str, Field] = {}
        for base in reversed(bases):
            declared.update(getattr(base, "_declared_fields", {}))
        for key, val in list(ns.items()):
            if isinstance(val, Field):
                declared[key] = ns.pop(key)
        ns["_declared_fields"] = declared
        return super().__new__(mcs, name, bases, ns)


class Serializer(metaclass=SerializerMeta):
    _declared_fields: dict[str, Field]

    def __init__(
        self,
        instance: Any = None,
        *,
        data: Any = _MISSING,
        many: bool = False,
        partial: bool = False,
        context: dict[str, Any] | None = None,
    ) -> None:
        self.instance = instance
        self.initial_data = data
        self.many = many
        self.partial = partial
        self.context = context or {}
        self._validated: Any = _MISSING
        self._errors: dict[str, list[str]] | None = None
        self.fields = self.get_fields()
        for name, f in self.fields.items():
            f.bind(name)
            if isinstance(f, SerializerMethodField):
                f.parent = self

    def get_fields(self) -> dict[str, Field]:
        import copy

        return {k: copy.copy(v) for k, v in self._declared_fields.items()}

    # ---- validation ----
    def is_valid(self, *, raise_exception: bool = False) -> bool:
        if self._validated is _MISSING:
            if self.initial_data is _MISSING:
                raise AssertionError("Pass data=... before calling is_valid().")
            try:
                if self.many:
                    if not isinstance(self.initial_data, list):
                        raise ValidationFailed({"non_field_errors": ["Expected a list."]})
                    self._validated = [self._validate_one(d) for d in self.initial_data]
                else:
                    self._validated = self._validate_one(self.initial_data)
                self._errors = {}
            except ValidationFailed as e:
                self._validated = {}
                self._errors = e.fields
        if self._errors and raise_exception:
            raise ValidationFailed(self._errors)
        return not self._errors

    def _validate_one(self, data: Any) -> dict[str, Any]:
        if not isinstance(data, dict):
            raise ValidationFailed({"non_field_errors": ["Expected an object."]})
        errors: dict[str, list[str]] = {}
        out: dict[str, Any] = {}
        for name, f in self.fields.items():
            if f.read_only:
                continue
            raw = data.get(name, _MISSING)
            if raw is _MISSING:
                if self.partial:
                    continue
                if f.default is not _MISSING:
                    out[name] = f.default() if callable(f.default) else f.default
                elif f.required:
                    errors[name] = ["This field is required."]
                continue
            try:
                value = f.run_validation(raw)
                hook = getattr(self, f"validate_{name}", None)
                if hook is not None:
                    value = hook(value)
                out[name] = value
            except Invalid as e:
                errors.setdefault(name, []).append(str(e))
        if errors:
            raise ValidationFailed(errors)
        try:
            return self.validate(out)
        except Invalid as e:
            raise ValidationFailed({"non_field_errors": [str(e)]}) from None

    def validate(self, attrs: dict[str, Any]) -> dict[str, Any]:
        return attrs

    @property
    def errors(self) -> dict[str, list[str]]:
        if self._errors is None:
            self.is_valid()
        return self._errors or {}

    @property
    def validated_data(self) -> Any:
        if self._validated is _MISSING:
            raise AssertionError("Call is_valid() first.")
        return self._validated

    # ---- output ----
    def to_representation(self, instance: Any) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for name, f in self.fields.items():
            if f.write_only:
                continue
            v = f.get_attribute(instance)
            if v is not None and is_model_instance(v):
                v = cursor_val(v)  # a related object is represented by its id
            out[name] = None if v is None else f.to_representation(v)
        return out

    @property
    def data(self) -> Any:
        if self.instance is not None or self.initial_data is _MISSING:
            src = self.instance
            if self.many:
                return [self.to_representation(i) for i in (src or [])]
            return self.to_representation(src)
        src = self.validated_data
        if self.many:
            return [self.to_representation(i) for i in src]
        return self.to_representation(src)


TYPE_FIELDS: dict[Any, type[Field]] = {
    str: CharField,
    int: IntegerField,
    float: FloatField,
    bool: BooleanField,
    _dt.datetime: DateTimeField,
    _uuid.UUID: UUIDField,
    dict: DictField,
    list: ListField,
}


def field_for_type(tp: Any, **kw: Any) -> Field:
    """Map a Python type annotation to a field instance (``Optional[X]`` allowed)."""
    import types
    import typing

    origin = typing.get_origin(tp)
    if origin in (typing.Union, getattr(types, "UnionType", None)):
        args = [a for a in typing.get_args(tp) if a is not type(None)]
        kw.setdefault("allow_null", True)
        if len(args) == 1:
            return field_for_type(args[0], **kw)
        return Field(**kw)
    if origin is list:
        (arg,) = typing.get_args(tp) or (Any,)
        child = field_for_type(arg) if arg is not Any else None
        return ListField(child, **kw)
    cls = TYPE_FIELDS.get(origin or tp)
    return cls(**kw) if cls else Field(**kw)


class ModelSerializer(Serializer):
    """Fields derived from the model via the configured backend.

        class RoomSerializer(ModelSerializer):
            class Meta:
                model = Room
                fields = ["id", "name", "owner"]       # or "__all__"
                read_only_fields = ["owner"]
    """

    class Meta:
        model: Any = None
        fields: Any = "__all__"
        exclude: tuple[str, ...] = ()
        read_only_fields: tuple[str, ...] = ()

    def get_fields(self) -> dict[str, Field]:
        from .db import get_backend

        declared = super().get_fields()
        meta = self.Meta
        if meta.model is None:
            raise TypeError(f"{type(self).__name__}.Meta.model is required")
        backend = get_backend()
        specs = backend.model_fields(meta.model)
        names = list(specs) if meta.fields == "__all__" else list(meta.fields)
        names = [n for n in names if n not in getattr(meta, "exclude", ())]
        out: dict[str, Field] = {}
        for n in names:
            if n in declared:
                out[n] = declared[n]
                continue
            spec = specs.get(n)
            if spec is None:
                raise TypeError(f"{type(self).__name__}.Meta.fields: {meta.model.__name__} has no field {n!r}")
            read_only = spec.read_only or n in getattr(meta, "read_only_fields", ())
            f = field_for_type(spec.tp, required=False if read_only else spec.required, read_only=read_only)
            if spec.max_length is not None and hasattr(f, "max_length"):
                f.max_length = spec.max_length  # type: ignore[attr-defined]
            attr = getattr(backend, "value_attr", None)
            if attr is not None:
                f.source = attr(meta.model, n)
            out[n] = f
        for n, f in declared.items():  # declared-only fields (e.g. SerializerMethodField)
            out.setdefault(n, f)
        return out
