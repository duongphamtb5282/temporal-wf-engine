"""Reference paths such as ``$.input.order_id`` or ``$.response.body.items[0].id``."""

import re
from typing import Any

ROOTS = frozenset({"input", "vars", "response"})
_TOKEN = re.compile(r"\.([A-Za-z0-9_-]+)|\[(\d+)\]")


class MissingType:
    def __repr__(self) -> str:
        return "MISSING"

    def __bool__(self) -> bool:
        return False


MISSING = MissingType()


class PathError(ValueError):
    """A reference string is not a valid path."""


class ReferenceMissing(LookupError):
    """A valid path points at nothing."""

    def __init__(self, path: str):
        super().__init__(path)
        self.path = path


def is_ref(value: Any) -> bool:
    return isinstance(value, str) and (value == "$" or value.startswith("$."))


def parse_path(path: str) -> list[str | int]:
    if not isinstance(path, str) or not path.startswith("$"):
        raise PathError(f"Reference must start with '$': {path!r}")
    rest = path[1:]
    tokens: list[str | int] = []
    position = 0
    while position < len(rest):
        match = _TOKEN.match(rest, position)
        if not match:
            raise PathError(f"Invalid reference: {path!r}")
        tokens.append(match.group(1) if match.group(1) is not None else int(match.group(2)))
        position = match.end()
    return tokens


def validate_ref(path: str, *, allowed_roots: frozenset[str] = ROOTS) -> None:
    tokens = parse_path(path)
    if not tokens or not isinstance(tokens[0], str) or tokens[0] not in allowed_roots:
        raise PathError(f"Reference root must be one of {sorted(allowed_roots)}: {path!r}")


def resolve_path(path: str, context: dict[str, Any]) -> Any:
    """Return the value at ``path`` or ``MISSING``."""
    current: Any = context
    for token in parse_path(path):
        if isinstance(token, int):
            if not isinstance(current, list) or token >= len(current):
                return MISSING
            current = current[token]
        else:
            if not isinstance(current, dict) or token not in current:
                return MISSING
            current = current[token]
    return current


def resolve_structure(value: Any, context: dict[str, Any]) -> Any:
    """Replace every string that is exactly a path with its value, keeping its type."""
    if is_ref(value):
        resolved = resolve_path(value, context)
        if resolved is MISSING:
            raise ReferenceMissing(value)
        return resolved
    if isinstance(value, dict):
        return {key: resolve_structure(item, context) for key, item in value.items()}
    if isinstance(value, list):
        return [resolve_structure(item, context) for item in value]
    return value


def iter_refs(value: Any):
    """Yield every reference string inside a structure."""
    if is_ref(value):
        yield value
    elif isinstance(value, dict):
        for item in value.values():
            yield from iter_refs(item)
    elif isinstance(value, list):
        for item in value:
            yield from iter_refs(item)
