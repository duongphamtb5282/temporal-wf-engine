"""What the Temporal runtime cannot run (AD-8, AD-31)."""

from collections.abc import Iterator

from flow_core.domain.schema.definition import (
    ActionCompensation,
    ActionStep,
    FlowDefinition,
    ForEachStep,
    ParallelStep,
    PublishStep,
    RequestCompensation,
    RequestStep,
    Step,
    step_edges,
)
from flow_integrations.registry import get_action

# A history must stay within a few thousand events, and a fork cannot continue as new.
MAX_FORK_ACTIVITIES = 1000
# An activity gets 10 seconds more, and a worker that stops waits 75 seconds for it.
MAX_STEP_SECONDS = 50


def unsupported(definition: FlowDefinition) -> list[str]:
    """Why Temporal cannot run this flow. The definition is valid, so its graph has no cycle."""
    return [
        f"steps.{key}: {reason}"
        for key, step in definition.steps.items()
        for reason in (*_too_slow(step), *_too_many(definition, step))
    ]


def _too_slow(step: Step) -> Iterator[str]:
    for part, call in (("", step), ("compensate: ", getattr(step, "compensate", None))):
        seconds = _limit_seconds(call)
        if seconds > MAX_STEP_SECONDS:
            yield f"{part}{_says(seconds)}"
    confirm = getattr(step, "confirm", None)
    if confirm is not None and confirm.timeout_seconds > MAX_STEP_SECONDS:
        yield f"confirm: {_says(confirm.timeout_seconds)}"


def _says(seconds: float) -> str:
    return (
        f"its limit of {seconds:g} seconds is above {MAX_STEP_SECONDS} seconds."
        " Let another system do longer work and answer with a signal."
    )


def _limit_seconds(call: object) -> float:
    if isinstance(call, (RequestStep, RequestCompensation)):
        return call.timeout_seconds
    if isinstance(call, (ActionStep, ActionCompensation)):
        action = get_action(call.action)
        return action.timeout_seconds if action else 0  # validation reports an unknown one
    return 0


def _too_many(definition: FlowDefinition, step: Step) -> Iterator[str]:
    count = _fork_activities(definition, step)
    if count > MAX_FORK_ACTIVITIES:
        yield (
            f"up to {count} activities can run in this fork, counting retries."
            f" At most {MAX_FORK_ACTIVITIES} are allowed."
        )


def _fork_activities(definition: FlowDefinition, step: Step) -> int:
    """In the worst case: each branch takes its longest way, and each attempt but the last fails.
    What Temporal itself repeats does not count, because it adds nothing to the history."""

    if isinstance(step, ParallelStep):
        return sum(_longest_from(definition, branch.start) for branch in step.branches.values())
    if isinstance(step, ForEachStep):
        return step.max_items * _longest_from(definition, step.body.start)
    return 0


def _longest_from(definition: FlowDefinition, start: str) -> int:
    """Without recursion, because a branch can have more steps than Python can recurse."""
    longest: dict[str, int] = {}
    waiting = [start]
    while waiting:
        here = definition.steps[waiting[-1]]
        after = [target for _, target in step_edges(here)]
        unknown = [target for target in after if target not in longest]
        if unknown:
            waiting.extend(unknown)
            continue
        longest[waiting.pop()] = _activities(here) + max(
            (longest[target] for target in after), default=0
        )
    return longest[start]


def _activities(step: Step) -> int:
    if getattr(step, "detach", False):
        return 1  # it starts another run, which does the work
    if isinstance(step, RequestStep):
        return step.retry.max_attempts
    return int(isinstance(step, (ActionStep, PublishStep)))
