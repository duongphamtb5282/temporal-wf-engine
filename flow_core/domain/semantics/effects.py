"""Which steps and requests can change something, and what is known about one that failed (AD-33)."""

from typing import Any

from ..schema.definition import ActionStep, PublishStep, RequestStep
from .retry import SAFE_METHODS

READING_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})


def changes_something(method: str) -> bool:
    return method not in READING_METHODS


def has_effect(step: Any) -> bool:
    """Whether the step can change something outside the run."""
    if isinstance(step, RequestStep):
        return changes_something(step.method or "POST")
    return isinstance(step, (ActionStep, PublishStep))


def repeatable(method: str, idempotent: bool) -> bool:
    """Whether sending the request twice has the same effect as sending it once."""
    return idempotent or method in SAFE_METHODS


def had_no_effect(*, sent: bool, status: int | None) -> bool:
    """Whether a failed attempt certainly changed nothing: it never left, or it was refused.
    After 408 the service may still have done the work."""
    return not sent or (status is not None and 400 <= status < 500 and status != 408)
