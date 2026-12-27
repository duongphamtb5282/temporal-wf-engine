"""Conditions as data: ``all`` / ``any`` / ``not`` groups of ``{var|ref, op, value}`` leaves.

An unknown operator fails validation. A missing value is an error, never "true".
"""

from typing import Any

from .expressions import to_decimal
from .paths import (
    MISSING,
    PathError,
    ReferenceMissing,
    resolve_path,
    resolve_structure,
    validate_ref,
)

OPERATORS = frozenset({"eq", "ne", "gt", "gte", "lt", "lte", "in", "not_in", "contains", "exists"})
_GROUPS = ("all", "any", "not")
_LEAF_KEYS = {"var", "ref", "op", "value"}

# What is kept of one check.
TRUE, FALSE, SKIPPED, ERROR = "1", "0", "-", "!"


class ConditionError(ValueError):
    """A condition could not be evaluated."""


def validate_condition(condition: Any, where: str = "condition") -> list[str]:
    errors: list[str] = []
    if not isinstance(condition, dict):
        return [f"{where}: must be an object."]
    group_keys = [key for key in _GROUPS if key in condition]
    if group_keys:
        if len(condition) != 1:
            return [f"{where}: a group has exactly one of all, any, not."]
        key = group_keys[0]
        if key == "not":
            return validate_condition(condition["not"], f"{where}.not")
        children = condition[key]
        if not isinstance(children, list) or not children:
            return [f"{where}.{key}: must be a non-empty list."]
        for index, child in enumerate(children):
            errors.extend(validate_condition(child, f"{where}.{key}[{index}]"))
        return errors
    unknown = set(condition) - _LEAF_KEYS
    if unknown:
        return [f"{where}: unknown keys {sorted(unknown)}."]
    if ("var" in condition) == ("ref" in condition):
        return [f"{where}: exactly one of var or ref is required."]
    if condition.get("op") not in OPERATORS:
        return [f"{where}: unknown operator {condition.get('op')!r}."]
    try:
        if "ref" in condition:
            validate_ref(condition["ref"])
    except PathError as error:
        errors.append(f"{where}: {error}")
    return errors


def count_checks(condition: dict[str, Any]) -> int:
    """How many ``{var|ref, op, value}`` leaves the condition has."""
    if "not" in condition:
        return count_checks(condition["not"])
    children = condition.get("all", condition.get("any"))
    return 1 if children is None else sum(map(count_checks, children))


def evaluate_condition(
    condition: dict[str, Any], context: dict[str, Any], seen: list[str] | None = None
) -> bool:
    """Whether the condition holds.

    ``seen`` gets the result of each check, in the order of the document: ``TRUE``, ``FALSE``,
    ``SKIPPED`` if the result was clear without it, or ``ERROR`` as the last one if the
    evaluation raises. It never gets a value that was compared."""
    seen = [] if seen is None else seen
    if "all" in condition:
        return _group(condition["all"], context, seen, decides=False)
    if "any" in condition:
        return _group(condition["any"], context, seen, decides=True)
    if "not" in condition:
        return not evaluate_condition(condition["not"], context, seen)
    seen.append(ERROR)
    holds = _check(condition, context)
    seen[-1] = TRUE if holds else FALSE
    return holds


def _group(
    children: list[dict[str, Any]], context: dict[str, Any], seen: list[str], *, decides: bool
) -> bool:
    """Stops at the first child whose result is ``decides``."""
    for index, child in enumerate(children, start=1):
        if evaluate_condition(child, context, seen) is decides:
            seen.extend(SKIPPED * sum(map(count_checks, children[index:])))
            return decides
    return not decides


def _check(condition: dict[str, Any], context: dict[str, Any]) -> bool:
    path = condition["ref"] if "ref" in condition else f"$.vars.{condition['var']}"
    left = resolve_path(path, context)
    operator = condition["op"]
    if operator == "exists":
        expected = condition.get("value", True)
        return (left is not MISSING and left is not None) is bool(expected)
    if left is MISSING:
        raise ConditionError(f"Value is missing: {path}")
    try:
        right = resolve_structure(condition.get("value"), context)
    except ReferenceMissing as error:
        raise ConditionError(f"Value is missing: {error.path}") from error
    return compare(operator, left, right)


def values_equal(left: Any, right: Any) -> bool:
    if isinstance(left, bool) or isinstance(right, bool):
        return left is right if isinstance(left, bool) and isinstance(right, bool) else False
    if isinstance(left, str) and isinstance(right, str):
        return left == right
    left_number, right_number = to_decimal(left), to_decimal(right)
    if left_number is not None and right_number is not None:
        return left_number == right_number
    return left == right


def compare(operator: str, left: Any, right: Any) -> bool:
    if operator == "eq":
        return values_equal(left, right)
    if operator == "ne":
        return not values_equal(left, right)
    if operator in ("in", "not_in"):
        if not isinstance(right, list):
            raise ConditionError("in / not_in need a list value.")
        found = any(values_equal(left, item) for item in right)
        return found if operator == "in" else not found
    if operator == "contains":
        if isinstance(left, str):
            return isinstance(right, str) and right in left
        if isinstance(left, list):
            return any(values_equal(item, right) for item in left)
        raise ConditionError("contains needs a string or list on the left.")
    left_number, right_number = to_decimal(left), to_decimal(right)
    if left_number is not None and right_number is not None:
        ordered = (left_number, right_number)
    elif isinstance(left, str) and isinstance(right, str):
        ordered = (left, right)
    else:
        raise ConditionError(f"Cannot order {left!r} and {right!r}.")
    if operator == "gt":
        return ordered[0] > ordered[1]
    if operator == "gte":
        return ordered[0] >= ordered[1]
    if operator == "lt":
        return ordered[0] < ordered[1]
    return ordered[0] <= ordered[1]
