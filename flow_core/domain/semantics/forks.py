"""Which branches a fork starts, and what their results become. Without any runtime."""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from flow_common.errors import ErrorCategory, Failure

from ..schema.definition import ForEachStep, ParallelStep
from .paths import resolve_path
from .steps import StepFailed

FOR_EACH_LIMIT = "FOR_EACH_LIMIT"
FOR_EACH_ITEMS_INVALID = "FOR_EACH_ITEMS_INVALID"
JOIN_FAILED = "JOIN_FAILED"
JOIN_TIMEOUT = "JOIN_TIMEOUT"


@dataclass(frozen=True)
class BranchPlan:
    name: str
    # Declaration order of a parallel branch, place in the list of a for_each.
    index: int
    start: str
    vars: dict[str, Any]
    # Waits until a branch before it has ended.
    held: bool = False


@dataclass(frozen=True)
class BranchOutcome:
    name: str
    index: int
    # A ``BranchStatus``.
    status: str
    error_code: str
    vars: Mapping[str, Any]


def plan(
    step: ParallelStep | ForEachStep,
    run_input: Mapping[str, Any],
    run_vars: Mapping[str, Any],
    *,
    max_items: int,
) -> list[BranchPlan]:
    """The branches in the order in which they start. ``max_items`` is the engine's limit."""
    if isinstance(step, ParallelStep):
        return [
            BranchPlan(name, index, ref.start, dict(run_vars))
            for index, (name, ref) in enumerate(step.branches.items())
        ]
    items = resolve_path(step.items, {"input": run_input, "vars": run_vars})
    if not isinstance(items, list):
        raise StepFailed(Failure(FOR_EACH_ITEMS_INVALID, ErrorCategory.VALIDATION))
    if len(items) > min(step.max_items, max_items):
        raise StepFailed(Failure(FOR_EACH_LIMIT, ErrorCategory.VALIDATION))
    return [
        BranchPlan(
            str(index),
            index,
            step.body.start,
            {**run_vars, step.item_var: item},
            held=index >= step.concurrency,
        )
        for index, item in enumerate(items)
    ]


def results(
    step: ParallelStep | ForEachStep,
    outcomes: Iterable[BranchOutcome],
    run_vars: Mapping[str, Any],
) -> Any:
    """What the fork leaves in the variables: of each branch how it ended and what it changed.
    ``outcomes`` are in the order in which the branches started."""

    def entry(outcome: BranchOutcome) -> dict[str, Any]:
        changed = {
            name: value
            for name, value in outcome.vars.items()
            if name not in run_vars or run_vars[name] != value
        }
        return {
            "status": outcome.status.lower(),
            "error_code": outcome.error_code,
            "vars": changed,
        }

    if isinstance(step, ParallelStep):
        return {outcome.name: entry(outcome) for outcome in outcomes}
    return [{"index": outcome.index, **entry(outcome)} for outcome in outcomes]


def first_failure(outcomes: Iterable[BranchOutcome]) -> str:
    """The code of the first branch that failed, or ``JOIN_FAILED`` if none gave one."""
    codes = (outcome.error_code for outcome in outcomes if outcome.status == "FAILED")
    return next(filter(None, codes), JOIN_FAILED)
