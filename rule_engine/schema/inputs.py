"""Compile a flow's input fields into a pydantic model and a JSON Schema."""

from datetime import date, datetime
from decimal import Decimal
from typing import Annotated, Any, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, StrictBool, StrictInt, StrictStr, create_model

from .definition import FieldSpec

_ITEM_TYPES: dict[str, Any] = {
    "string": StrictStr,
    "integer": StrictInt,
    "decimal": Decimal,
    "boolean": StrictBool,
}


def _field_type(spec: FieldSpec) -> Any:
    constraints: dict[str, Any] = {}
    if spec.type == "string":
        base: Any = StrictStr
        if spec.max_length:
            constraints["max_length"] = spec.max_length
    elif spec.type == "integer":
        base = StrictInt
    elif spec.type == "decimal":
        base = Decimal
    elif spec.type == "boolean":
        base = StrictBool
    elif spec.type == "date":
        base = date
    elif spec.type == "datetime":
        base = datetime
    elif spec.type == "enum":
        base = Literal[tuple(spec.choices or [])]  # type: ignore[valid-type]
    elif spec.type == "list":
        base = list[_ITEM_TYPES[spec.item_type]] if spec.item_type else list[Any]
    else:
        base = dict[str, Any]
    if spec.type in ("integer", "decimal"):
        if spec.min is not None:
            constraints["ge"] = int(spec.min) if spec.type == "integer" else spec.min
        if spec.max is not None:
            constraints["le"] = int(spec.max) if spec.type == "integer" else spec.max
    return Annotated[base, Field(**constraints)] if constraints else base


def compile_input_model(fields: list[FieldSpec], name: str = "FlowInput") -> type[BaseModel]:
    definitions: dict[str, Any] = {}
    for spec in fields:
        field_type = _field_type(spec)
        if spec.required:
            definitions[spec.name] = (field_type, ...)
        else:
            definitions[spec.name] = (Optional[field_type], spec.default)  # noqa: UP007, UP045
    return create_model(name, __config__=ConfigDict(extra="forbid"), **definitions)


def json_schema(model: type[BaseModel]) -> dict[str, Any]:
    return model.model_json_schema()


def sensitive_names(fields: list[FieldSpec]) -> frozenset[str]:
    return frozenset(spec.name for spec in fields if spec.sensitive)
