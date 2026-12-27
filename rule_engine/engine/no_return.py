"""The point after which a run is not undone (AD-33).

It is read from what the steps have written down, so it cannot disagree with them. Those rows
are written under the lock of the run, and a cancel takes the same lock: either the cancel comes
first and the step does not happen, or the step may have happened and the cancel is refused."""

from ..models import FlowRun, FlowStepRun, ReceiptState, StepKind, StepReceipt, StepStatus
from ..schema.definition import FlowDefinition


class CancelledInTime(Exception):
    """The run was cancelled before its final step, which must not happen any more."""


def passed(run: FlowRun, defn: FlowDefinition) -> bool:
    """Whether a final step has taken effect, or may have. Call with the run locked."""
    final = [key for key, step in defn.steps.items() if getattr(step, "no_return", False)]
    if not final:
        return False
    sent = StepReceipt.objects.filter(run=run, step_key__in=final).exclude(state=ReceiptState.VOID)
    done = FlowStepRun.objects.filter(
        run=run, step_key__in=final, kind=StepKind.FORWARD, status=StepStatus.SUCCEEDED
    )
    return sent.exists() or done.exists()


def was_cancelled(run: FlowRun) -> bool:
    """Call with the run locked, right before a final step."""
    return FlowRun.objects.filter(pk=run.pk, cancel_requested=True).exists()


def enter(run: FlowRun) -> None:
    """Call in the transaction of the step, with nothing written in it yet that must stay."""
    if was_cancelled(run):
        raise CancelledInTime
