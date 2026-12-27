"""Which steps of a failed run are undone, and in which order (AD-33)."""

from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from flow_common.errors import ACTION_CRASHED, ErrorCategory, Failure
from flow_integrations.http.request_step import (
    CONNECTOR_UNAVAILABLE,
    RESPONSE_TOO_LARGE,
    RequestResult,
    accepts,
)

from ..domain.schema.definition import FlowDefinition, RequestSpec, RequestStep
from ..domain.semantics import versions
from ..domain.semantics.retry import status_category
from ..models import FlowRun, FlowStepRun, ReceiptState, StepKind, StepReceipt, StepStatus
from .receipts import possible_effects

# The service was told to undo the step, or said that there is nothing to undo.
FINISHED = (StepStatus.SUCCEEDED, StepStatus.SKIPPED)
NOT_IMPLEMENTED = 501


@dataclass(frozen=True)
class Effect:
    branch_key: str
    step_key: str
    # What an answer gave that never reached the variables.
    saved: dict[str, Any] = field(default_factory=dict)
    # It may have taken effect or not.
    uncertain: bool = False


@dataclass(frozen=True)
class Undo:
    effect: Effect
    step: Any

    @property
    def branch_key(self) -> str:
        return self.effect.branch_key

    @property
    def step_key(self) -> str:
        return self.effect.step_key

    @property
    def by_action(self) -> bool:
        """Whether an action undoes it, so that the undo is in the database."""
        return self.step.compensate.type == "action"

    @property
    def needs_the_result(self) -> bool:
        return isinstance(self.step, RequestStep) and self.step.uses_own_result(
            self.step.compensate
        )


def pending(run: FlowRun, defn: FlowDefinition) -> Iterator[Undo]:
    """What is still to be undone, last step first."""
    done = set(
        FlowStepRun.objects.filter(
            run=run, kind=StepKind.COMPENSATION, status__in=FINISHED
        ).values_list("branch_key", "step_key")
    )
    find = _effects if run.semantics_version >= versions.SAFE_UNDO else _successes
    for effect in find(run):
        step = defn.steps.get(effect.step_key)
        declared = getattr(step, "compensate", None) is not None
        if declared and (effect.branch_key, effect.step_key) not in done:
            yield Undo(effect, step)


def give_up_unanswered(run: FlowRun) -> None:
    """No answer can come any more: all branches have ended and their workers are gone."""
    StepReceipt.objects.filter(run=run, kind=StepKind.FORWARD, state=ReceiptState.SENT).update(
        state=ReceiptState.UNKNOWN
    )


def was_needed(run: FlowRun) -> bool:
    return FlowStepRun.objects.filter(run=run, kind=StepKind.COMPENSATION).exists()


def may_work_later(failure: Failure, http_status: int | None) -> bool:
    """Whether to keep trying: the service, or the code that undoes the step, is out of order.
    Anything else is a refusal that a person has to look at, such as rejected credentials."""
    if failure.category == ErrorCategory.UNAVAILABLE:
        return True
    if http_status is not None:
        # An error page that is too long says so with its status only.
        broken = http_status >= 500 and http_status != NOT_IMPLEMENTED
        return broken or status_category(http_status) == ErrorCategory.UNAVAILABLE
    return failure.code in (ACTION_CRASHED, CONNECTOR_UNAVAILABLE)


def has_worked(request: RequestSpec, result: RequestResult) -> bool:
    """An answer that is too long to read is good enough, unless its content matters."""
    if result.ok:
        return True
    return (
        result.failure.code == RESPONSE_TOO_LARGE
        and request.kind == "rest"
        and request.retry.retry_when is None
        and accepts(request, result.http_status)
    )


def began(run: FlowRun, row: Undo, kind: str) -> datetime | None:
    """When the first attempt to undo this step, or to ask about it, began. None while that is
    still under way."""
    first = FlowStepRun.objects.filter(
        run=run, kind=kind, branch_key=row.branch_key, step_key=row.step_key
    ).order_by("attempt")
    return first.values_list("started_at", flat=True).first()


def _rows(run: FlowRun):
    return FlowStepRun.objects.filter(run=run, kind=StepKind.FORWARD).order_by("-pk")


def _successes(run: FlowRun) -> Iterator[Effect]:
    """Version 1: only what was recorded as succeeded."""
    rows = _rows(run).filter(status=StepStatus.SUCCEEDED)
    for branch_key, step_key in rows.values_list("branch_key", "step_key").iterator():
        yield Effect(branch_key, step_key)


def _effects(run: FlowRun) -> Iterator[Effect]:
    """Every step that succeeded or may have: a request counts unless each attempt certainly
    had no effect. A step takes the place of its last attempt. One that was never recorded,
    because its worker died, takes the place of the moment it was sent."""
    requests = {}
    sent = {}
    for branch_key, step_key, saved, state, at in (
        possible_effects(run.pk)
        .order_by("pk")
        .values_list("branch_key", "step_key", "saved", "state", "created_at")
    ):
        key = (branch_key, step_key)
        requests[key] = Effect(branch_key, step_key, saved, state != ReceiptState.DONE)
        sent[key] = at
    last = {}
    rows = _rows(run).values_list("branch_key", "step_key", "status", "created_at")
    for branch_key, step_key, status, at in rows:
        last.setdefault((branch_key, step_key), (status, at))
    unrecorded = [key for key in sent if key not in last]
    for key, (status, at) in last.items():
        while unrecorded and sent[unrecorded[-1]] > at:
            yield requests[unrecorded.pop()]
        if status == StepStatus.SUCCEEDED:
            yield Effect(*key)
        elif key in requests:
            yield requests[key]
    while unrecorded:
        yield requests[unrecorded.pop()]
