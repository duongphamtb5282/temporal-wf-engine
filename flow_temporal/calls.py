"""Which activity does the work of a step: its name, queue, time limit and variables."""

import hashlib
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from flow_core.domain.schema.definition import (
    ActionStep,
    PublishStep,
    RequestCompensation,
    RequestSpec,
    RequestStep,
)
from flow_core.domain.semantics.paths import PathError, iter_refs, parse_path

from .messages import FLOW_QUEUE

EFFECTS = "effects"
REQUESTS = "requests"

# The limit of an action is known only to the registry of the host.
LONGEST = timedelta(seconds=60)
# What an activity gets on top of the time limits of its requests (AD-31).
MARGIN_SECONDS = 10
MAX_FAIRNESS_KEY_BYTES = 64


@dataclass(frozen=True)
class Task:
    activity: str
    queue: str
    timeout: timedelta


def forward(
    step: ActionStep | RequestStep | PublishStep,
    *,
    hands_off: bool,
    connector_queues: tuple[str, ...] = (),
) -> Task:
    if hands_off:
        return Task("spawn_child", EFFECTS, LONGEST)
    if isinstance(step, RequestStep):
        queue = _queue_of(step.connector, connector_queues)
        return Task("send_request", queue, _time_for(step, step.confirm))
    name = "queue_message" if isinstance(step, PublishStep) else "run_action"
    return Task(name, EFFECTS, LONGEST)


def undo(step: ActionStep | RequestStep, *, connector_queues: tuple[str, ...] = ()) -> Task:
    """One activity may ask with ``confirm`` and then undo."""
    if isinstance(step.compensate, RequestCompensation):
        timeout = _time_for(step.compensate, getattr(step, "confirm", None))
        queue = _queue_of(step.compensate.connector, connector_queues)
        return Task("run_compensation", queue, timeout)
    return Task("run_compensation", EFFECTS, LONGEST)


def _queue_of(connector: str, with_own_queue: tuple[str, ...]) -> str:
    return f"{REQUESTS}.{connector}" if connector in with_own_queue else REQUESTS


def queue_beside(own_queue: str, name: str) -> str:
    """Hosts that share a cluster put the same prefix before all their queues."""
    return own_queue.removesuffix(FLOW_QUEUE) + name


def fairness_key(scope: str) -> str:
    """Temporal takes 64 bytes and a scope can be longer."""
    data = scope.encode()
    return scope if len(data) <= MAX_FAIRNESS_KEY_BYTES else hashlib.sha256(data).hexdigest()


def needed(step: Any, run_vars: dict[str, Any]) -> dict[str, Any]:
    """The variables that the step refers to, also in ``confirm``, ``compensate`` and
    ``retry_when``. A history is limited, so nothing else is sent."""
    names = set(_names_in(step.model_dump(by_alias=True)))
    if None in names:
        return dict(run_vars)
    return {name: value for name, value in run_vars.items() if name in names}


def _time_for(*requests: RequestSpec | Any | None) -> timedelta:
    seconds = sum(request.timeout_seconds for request in requests if request is not None)
    return min(timedelta(seconds=seconds + MARGIN_SECONDS), LONGEST)


def _names_in(part: Any) -> Iterator[str | None]:
    """None stands for all variables. A check in ``retry_when`` names a variable without a path.
    The same key in a body only sends a variable too many."""
    for ref in iter_refs(part):
        try:
            root, *rest = [*parse_path(ref), None]
        except PathError:
            continue  # the activity reports it
        if root in (None, "vars"):
            yield rest[0] if rest else None
    yield from _checked(part)


def _checked(part: Any) -> Iterator[str]:
    if isinstance(part, dict):
        if isinstance(part.get("var"), str):
            yield part["var"]
        for item in part.values():
            yield from _checked(item)
    elif isinstance(part, list):
        for item in part:
            yield from _checked(item)
