"""What a pydantic model accepts and dumps, as plain data that is the same in every process.

It is made from the core schema, which is all that pydantic validates and dumps with. So every
setting that has an effect is in it, also those that a JSON schema leaves out. Code cannot be
described: of a validator, a serializer or a default factory only its presence is recorded, and
of a ``functools.partial`` also the name and the arguments.
"""

import dataclasses
import json
import re
from collections.abc import Mapping, Sequence, Set
from datetime import timezone
from enum import Enum
from functools import partial
from typing import Any
from zoneinfo import ZoneInfo

from pydantic import BaseModel, Secret, SecretBytes, SecretStr
from pydantic_core import PydanticSerializationError, to_jsonable_python

# Names, documentation and identities. No flow can notice them.
_NODE_LABELS = frozenset(
    {"ref", "metadata", "cls", "cls_name", "cls_repr", "model_name", "dataclass_name"}
    | {"generic_origin", "frozen"}
)
_CONFIG_LABELS = frozenset(
    {"title", "frozen", "hide_input_in_errors", "loc_by_alias", "validation_error_cause"}
    | {"cache_strings"}
)
_VALUES = frozenset({"default", "expected", "members"})
_CLASS_CHECKS = frozenset({"is-instance", "is-subclass"})
_CODE = {"code": True}


def model_shape(model: type[BaseModel]) -> Any:
    """Raises ``PydanticUserError`` or ``PydanticUndefinedAnnotation`` if the model is unfinished."""
    model.model_rebuild()  # does nothing, unless the model waits for its first use
    return _Shape().of(model.__pydantic_core_schema__)


class _Shape:
    """Models that are used more than once, or contain themselves, are described once and get
    a number in the order in which they are met. Their names have no meaning, and describing
    each use would take exponential time."""

    def __init__(self) -> None:
        self._schemas: dict[str, Any] = {}
        self._numbers: dict[str, int] = {}
        self._definitions: dict[int, Any] = {}

    def of(self, schema: Any) -> dict[str, Any]:
        return {"schema": self._node(schema), "definitions": self._definitions}

    def _node(self, node: Any) -> Any:
        if isinstance(node, Mapping):
            kind = node.get("type")
            return self._schema(kind, node) if isinstance(kind, str) else self._mapping(node)
        if isinstance(node, list | tuple):
            return [self._node(item) for item in node]
        # A class that is not a value is called, for example to make a default.
        return _CODE if isinstance(node, type) else _value(node)

    def _mapping(self, node: Mapping[Any, Any]) -> dict[str, Any]:
        return {key: self._node(node[raw]) for key, raw in _sorted_keys(node)}

    def _schema(self, kind: str, node: Mapping[str, Any]) -> Any:
        if kind == "definitions":
            self._schemas |= {definition["ref"]: definition for definition in node["definitions"]}
            return self._node(node["schema"])
        shape = {key: self._part(key, node[key]) for key in sorted(node) if key not in _NODE_LABELS}
        if kind in _CLASS_CHECKS:
            shape["cls"] = getattr(node["cls"], "__qualname__", "")
        return shape

    def _part(self, key: str, value: Any) -> Any:
        if key == "schema_ref":
            return self._number(value)
        if key in _VALUES:
            return _value(value)
        if key == "config":
            return self._mapping({k: v for k, v in value.items() if k not in _CONFIG_LABELS})
        if key == "computed_fields":
            value = sorted(value, key=lambda field: field["property_name"])
        return self._node(value)

    def _number(self, ref: str) -> int:
        if ref not in self._numbers:
            number = self._numbers[ref] = len(self._numbers)
            self._definitions[number] = self._node(self._schemas[ref])
        return self._numbers[ref]


def _value(value: Any) -> Any:
    """A default, a pattern or an allowed value. Two values that differ in kind but have the same
    text are not the same. Only the items of a set are sorted: the order of a list has a meaning,
    and the one of a set differs between processes."""
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, Enum):
        return {"enum": _value(value.value)}
    if isinstance(value, str | int | float):
        return value
    if isinstance(value, BaseModel):
        names = type(value).model_fields
        fields = {name: getattr(value, name) for name in names} | (value.model_extra or {})
        return {"object": _value(fields)}
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        names = [field.name for field in dataclasses.fields(value)]
        return {"object": _value({name: getattr(value, name) for name in names})}
    if isinstance(value, Mapping):
        return {"dict": {key: _value(value[raw]) for key, raw in _sorted_keys(value)}}
    if isinstance(value, Set):
        return {_kind(value): sorted((_value(item) for item in value), key=_text)}
    if isinstance(value, Sequence):
        items = [_value(item) for item in value]
        return items if isinstance(value, list) else {_kind(value): items}
    if isinstance(value, re.Pattern):
        return {"pattern": _value(value.pattern), "flags": value.flags}
    if isinstance(value, Secret | SecretStr | SecretBytes):  # its text is always the same stars
        return {"secret": _value(value.get_secret_value())}
    if isinstance(value, ZoneInfo | timezone):
        return {"zone": str(value)}
    if isinstance(value, partial):  # pydantic checks a limit so, if the type cannot do it
        name = getattr(value.func, "__qualname__", "")
        return {"code": name, "args": _value(value.args), "options": _value(value.keywords)}
    if isinstance(value, type):
        return {"class": value.__qualname__}
    if callable(value):
        return _CODE
    try:
        return {"other": _kind(value), "text": to_jsonable_python(value)}
    except PydanticSerializationError:  # its text could contain a memory address
        return {"unknown": _kind(value)}


def _kind(value: Any) -> str:
    return type(value).__qualname__


def _sorted_keys(mapping: Mapping[Any, Any]) -> list[tuple[str, Any]]:
    """Each key as text, with the key itself."""
    return sorted(((_text(_value(key)), key) for key in mapping), key=lambda pair: pair[0])


def _text(value: Any) -> str:
    return json.dumps(value, sort_keys=True)
