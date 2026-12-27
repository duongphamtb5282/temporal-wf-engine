"""What is different between two definitions, for the person who approves the newer one (ADR 0045).

The two are compared as plain JSON, without a list of the fields that count. So a difference in a
part that nobody thought of is shown too, only in a more general area."""

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from flow_common.hashing import canonical_hash

# Leads to a value. An item of a list is found by its ``name`` if all items have one.
Path = tuple[str | int, ...]


class Area(StrEnum):
    STEP = "STEP"
    CONTRACT = "CONTRACT"
    CONNECTOR = "CONNECTOR"
    PERMISSION = "PERMISSION"
    UNDO = "UNDO"
    FLOW = "FLOW"


class ChangeKind(StrEnum):
    ADDED = "ADDED"
    REMOVED = "REMOVED"
    CHANGED = "CHANGED"
    REORDERED = "REORDERED"


@dataclass(frozen=True)
class Change:
    area: Area
    kind: ChangeKind
    path: Path
    before: Any
    after: Any


@dataclass(frozen=True)
class _Fact:
    """A value inside a step that an approver looks for by itself."""

    area: Area
    value: Any


_NO_FLOW: dict[str, Any] = {"input": {"fields": []}, "output": {}, "steps": {}}
_AREAS = {"steps": Area.STEP, "input": Area.CONTRACT, "output": Area.CONTRACT}
_FACTS: dict[Path, Area] = {
    ("connector",): Area.CONNECTOR,
    ("auth",): Area.CONNECTOR,
    ("compensate", "connector"): Area.CONNECTOR,
    ("compensate", "auth"): Area.CONNECTOR,
    ("send_permission",): Area.PERMISSION,
    ("undo",): Area.UNDO,
    ("undo_reason",): Area.UNDO,
    ("outcome",): Area.CONTRACT,
    ("signal",): Area.CONTRACT,
}
_CALLS: tuple[Path, ...] = (("action",), ("compensate", "action"))


def compare(
    before: Mapping[str, Any] | None,
    after: Mapping[str, Any],
    permissions: Mapping[str, str | None],
) -> list[Change]:
    """Every difference, each at the deepest place that has one. ``before`` is None if there is
    nothing to compare with: then everything is added.

    A part that is new, gone or replaced is shown as a whole, and the facts in it once more by
    themselves, so that nobody has to look for a connector in a new step. ``permissions`` has the
    one that each action needs. The definition does not say it, so another action shows it too."""
    old = _NO_FLOW if before is None else dict(before)
    new = dict(after)
    old_facts, new_facts = _facts(old, permissions), _facts(new, permissions)
    areas = {path: fact.area for path, fact in (old_facts | new_facts).items()}
    changes = []
    for kind, path, was, now in _differences(old, new, ()):
        changes.append(Change(_area(path, areas), kind, path, was, now))
        changes += _facts_inside(path, old_facts, new_facts)
    return changes


def _differences(old: Any, new: Any, path: Path) -> Iterator[tuple[ChangeKind, Path, Any, Any]]:
    if isinstance(old, dict) and isinstance(new, dict):
        yield from _differences_by_key(old, new, path)
        return
    if isinstance(old, list) and isinstance(new, list):
        old_named, new_named = _by_name(old), _by_name(new)
        if old_named is not None and new_named is not None:
            yield from _differences_by_key(old_named, new_named, path)
            yield from _difference_in_order(list(old_named), list(new_named), path)
            return
        if len(old) == len(new):
            for index, (was, now) in enumerate(zip(old, new, strict=True)):
                yield from _differences(was, now, (*path, index))
            return
    # Not ``==``, for which 1 and true are equal
    if canonical_hash(old) != canonical_hash(new):
        yield ChangeKind.CHANGED, path, old, new


def _differences_by_key(
    old: dict[str, Any], new: dict[str, Any], path: Path
) -> Iterator[tuple[ChangeKind, Path, Any, Any]]:
    for key in old | new:
        inner = (*path, key)
        if key not in new:
            yield ChangeKind.REMOVED, inner, old[key], None
        elif key not in old:
            yield ChangeKind.ADDED, inner, None, new[key]
        else:
            yield from _differences(old[key], new[key], inner)


def _difference_in_order(
    old: list[str], new: list[str], path: Path
) -> Iterator[tuple[ChangeKind, Path, Any, Any]]:
    """Nothing if the new items come after those that stayed, because then no item moved."""
    unmoved = [name for name in old if name in new] + [name for name in new if name not in old]
    if new != unmoved:
        yield ChangeKind.REORDERED, path, old, new


def _by_name(items: list[Any]) -> dict[str, Any] | None:
    """The items by their name, or None if they cannot be told apart by it."""
    named = {
        item["name"]: item
        for item in items
        if isinstance(item, dict) and isinstance(item.get("name"), str)
    }
    return named if len(named) == len(items) else None


def _area(path: Path, areas: Mapping[Path, Area]) -> Area:
    """That of the fact at ``path`` or around it, or else that of the part of the definition."""
    for size in range(len(path), 0, -1):
        if path[:size] in areas:
            return areas[path[:size]]
    return _AREAS.get(str(path[0]), Area.FLOW)


def _facts(definition: dict[str, Any], permissions: Mapping[str, str | None]) -> dict[Path, _Fact]:
    steps = definition.get("steps")
    found = {}
    for key in steps if isinstance(steps, dict) else ():
        step = steps[key]
        for fields, area in _FACTS.items():
            found["steps", key, *fields] = _Fact(area, _get(step, fields))
        if _get(step, ("type",)) == "await_signal":  # a publish step has a payload too
            found["steps", key, "payload"] = _Fact(Area.CONTRACT, _get(step, ("payload",)))
        for fields in _CALLS:
            permission = permissions.get(str(_get(step, fields)))
            found["steps", key, *fields, "permission"] = _Fact(Area.PERMISSION, permission)
    return {path: fact for path, fact in found.items() if fact.value is not None}


def _get(value: Any, keys: Path) -> Any:
    """None if there is no such value: a live version of an old release may have any shape."""
    for key in keys:
        if not isinstance(value, dict):
            return None
        value = value.get(key)
    return value


def _facts_inside(
    path: Path, old: Mapping[Path, _Fact], new: Mapping[Path, _Fact]
) -> Iterator[Change]:
    for place in dict.fromkeys((*old, *new)):
        if len(place) <= len(path) or place[: len(path)] != path:
            continue
        was, now = old.get(place), new.get(place)
        if was is None and now is not None:
            yield Change(now.area, ChangeKind.ADDED, place, None, now.value)
        elif was is not None and now is None:
            yield Change(was.area, ChangeKind.REMOVED, place, was.value, None)
        elif was is not None and now is not None and was != now:
            yield Change(now.area, ChangeKind.CHANGED, place, was.value, now.value)
