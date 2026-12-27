"""A runtime without step rows hands over the steps and branches of the run that it ends."""

import pytest

from flow_core.audit import seal as audit
from flow_core.domain.semantics.trail import Branch, Control, Signal, Step, Trail
from flow_core.execution import finalize, service
from flow_core.models import FlowAudit, FlowRun, FlowSignal, FlowStepRun, RunStatus
from flow_legacy import runner

from . import hooks
from .conftest import PRINCIPAL

WAIT = {
    "start": "wait",
    "steps": {
        "wait": {"type": "await_signal", "signal": "go", "next": "done"},
        "done": {"type": "end", "outcome": "ok"},
    },
}
GIVEN = Trail(
    steps=(Step("wait", "SUCCEEDED", at_ms=5, next_step="done"), Step("done", "SUCCEEDED")),
    branches=(Branch("fork", "a", "FAILED", error_code="HTTP_409", ended_ms=7),),
)


@pytest.fixture
def signalled(make_flow, start, all_clocks):
    """A run that got a signal after 15 seconds and a cancel after 20."""
    run = start(make_flow(WAIT), mode="async")
    all_clocks(15)
    service.send_signal(run.scope, run.pk, "go", {}, principal=PRINCIPAL)
    all_clocks(5)
    service.cancel_run(run.scope, run.pk, principal=hooks.OPERATOR, reason="by phone")
    FlowStepRun.objects.create(run=run, step_key="row", status="SUCCEEDED")
    return FlowRun.objects.get(pk=run.pk)


def _sealed():
    return audit.read_trail(FlowAudit.objects.get())


def test_signals_and_controls_come_from_the_database(signalled):
    """Whatever the runtime says about them, the rows are what really arrived."""
    given = Trail(
        steps=GIVEN.steps,
        branches=GIVEN.branches,
        signals=(Signal("invented"),),
        controls=(Control("INVENTED"),),
    )
    FlowSignal.objects.update(consumed_at=signalled.created_at)

    finalize.end_run(signalled, signalled.claim_epoch, RunStatus.FAILED, trail=given)

    assert _sealed() == Trail(
        steps=GIVEN.steps,
        branches=GIVEN.branches,
        signals=(Signal("go", received_ms=15_000, consumed_ms=0),),
        controls=(
            Control(
                "CANCEL",
                at_ms=20_000,
                actor_kind=hooks.OPERATOR.kind,
                actor_id=hooks.OPERATOR.id,
                reason="by phone",
                status_before="PENDING",
            ),
        ),
    )
    signalled.refresh_from_db()
    assert signalled.status == RunStatus.FAILED


def test_given_codes_are_kept_only_if_they_are_codes(signalled):
    """An action chooses its code, so a runtime may hand over a sentence with values."""
    sentence = "no stock for Ann"
    given = Trail(
        steps=(Step("wait", "FAILED", error_code=sentence),),
        branches=(Branch("fork", "a", "FAILED", error_code=sentence),),
    )

    finalize.end_run(signalled, signalled.claim_epoch, RunStatus.FAILED, trail=given)

    found = _sealed()
    assert [step.error_code for step in found.steps] == ["NOT_A_CODE"]
    assert [branch.error_code for branch in found.branches] == ["NOT_A_CODE"]


def test_empty_trail_is_a_trail(signalled):
    finalize.end_run(signalled, signalled.claim_epoch, RunStatus.FAILED, trail=Trail())

    assert _sealed().steps == ()


def test_run_that_has_ended_is_not_sealed_again(signalled):
    finalize.end_run(signalled, signalled.claim_epoch, RunStatus.FAILED, trail=GIVEN)

    with pytest.raises(runner.StaleClaim):
        finalize.end_run(signalled, signalled.claim_epoch, RunStatus.SUCCEEDED, trail=Trail())

    assert _sealed().steps == GIVEN.steps
