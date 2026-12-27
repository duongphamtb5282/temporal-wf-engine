"""What the Postgres runner commits together with the step row.

A worker dies at the moment it would record the step. Everything that belongs to the step must be
gone with it, or a new worker would do it twice."""

import pytest
from django.db.models import F

from flow_core.execution import attempts
from flow_core.models import FlowOutbox, FlowRun, FlowSecret, ReceiptState, StepReceipt
from flow_legacy import runner

from . import actions
from .conftest import WorkerDied
from .fakes import FakeSender, HttpTimeout, json_response

END = {"type": "end", "outcome": "ok"}
UNWRITE = {"type": "action", "action": "test.unwrite"}
CHARGE = {
    "type": "request",
    "connector": "shop",
    "kind": "rest",
    "method": "POST",
    "path": "/api/charge",
    "confirm": {"path": "/api/ask"},
    "next": "done",
}


def _flow(step):
    return {"start": "work", "steps": {"work": step, "done": END}}


@pytest.fixture
def dies_before_the_row(run_flow, monkeypatch):
    def go(step):
        def dies(*args, **kwargs):
            raise WorkerDied

        monkeypatch.setattr(runner, "_succeed_step", dies)
        with pytest.raises(WorkerDied):
            run_flow(_flow(step))

    return go


@pytest.mark.django_db(transaction=True)
def test_action_is_gone_with_its_row(dies_before_the_row):
    dies_before_the_row({"type": "action", "action": "test.write", "next": "done"})

    assert actions.CALLS == [("write", "work")]
    assert FlowSecret.objects.filter(ciphertext="x").exists() is False


@pytest.mark.django_db(transaction=True)
def test_message_is_gone_with_its_row(dies_before_the_row, settings):
    settings.RULE_ENGINE_PUBLISH_TOPICS = ["orders"]

    dies_before_the_row({"type": "publish", "topic": "orders", "next": "done"})

    assert FlowOutbox.objects.exists() is False


@pytest.mark.django_db(transaction=True)
def test_child_is_gone_with_its_row(dies_before_the_row):
    dies_before_the_row({"type": "action", "action": "test.write", "detach": True, "next": "done"})

    assert FlowRun.objects.get().detached_step == ""


@pytest.mark.django_db(transaction=True)
def test_confirmed_receipt_is_not_settled_without_its_row(connector, dies_before_the_row):
    FakeSender.queue.extend([HttpTimeout("x"), json_response(200, {"id": 81})])

    dies_before_the_row(CHARGE)

    assert len(FakeSender.calls) == 2
    assert StepReceipt.objects.get().state == ReceiptState.UNKNOWN


def test_worker_that_lost_its_claim_does_not_undo(run_flow, monkeypatch):
    """Another worker takes the run right before the action that undoes the step."""

    def taken_over(attempt, undo, *, began):
        FlowRun.objects.filter(pk=attempt.run.pk).update(claim_epoch=F("claim_epoch") + 1)

    monkeypatch.setattr(attempts, "ask_before_undo", taken_over)
    write = {"type": "action", "action": "test.write", "compensate": UNWRITE, "next": "done"}
    definition = _flow(write)
    definition["steps"]["done"] = {"type": "end", "outcome": "no", "error_code": "STOP"}

    run_flow(definition)

    assert actions.CALLS == [("write", "work")]
