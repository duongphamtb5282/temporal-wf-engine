"""A signal counts if it was saved before the deadline of the wait (ADR 0054, decision 3)."""

import pytest

from rule_engine.engine import service
from rule_engine.models import FlowRun, FlowSignal, RunStatus

from .conftest import PRINCIPAL

TIMEOUT = 60


def _wait(**extra):
    return {
        "type": "await_signal",
        "signal": "go",
        "payload": {"fields": [{"name": "by", "type": "string"}]},
        "timeout_seconds": TIMEOUT,
        "save": {"by": "$.response.by"},
        "next": "done",
        **extra,
    }


AFTER_TIMEOUT = {"again": _wait(), "late": {"type": "end", "outcome": "late"}}


def _flow(on_timeout):
    target = {on_timeout: AFTER_TIMEOUT[on_timeout]} if on_timeout else {}
    return {
        "output": {"by": "$.vars.by"},
        "start": "wait",
        "steps": {
            "wait": _wait(on_timeout=on_timeout),
            **target,
            "done": {"type": "end", "outcome": "in_time"},
        },
    }


@pytest.fixture
def waiting(make_flow, start, settle, all_clocks):
    def make(semantics_version, *, on_timeout=None):
        run = start(make_flow(_flow(on_timeout), semantics_version=semantics_version))
        settle()
        run.refresh_from_db()
        assert run.status == RunStatus.WAITING
        return run

    return make


def _send(run, by="Ann"):
    return service.send_signal(run.scope, run.pk, "go", {"by": by}, principal=PRINCIPAL)


@pytest.mark.parametrize(
    ("_case", "semantics_version", "sent_after", "outcome"),
    [
        ("in_time", 2, TIMEOUT - 1, "in_time"),
        ("at_the_deadline", 2, TIMEOUT, "late"),
        ("late", 2, TIMEOUT + 1, "late"),
        ("late_in_version_1", 1, TIMEOUT + 1, "in_time"),
    ],
)
def test_time_of_saving_decides(
    waiting, settle, all_clocks, _case, semantics_version, sent_after, outcome
):
    """The worker looks five minutes later, as after an outage."""
    run = waiting(semantics_version, on_timeout="late")

    all_clocks(sent_after)
    signal = _send(run)
    all_clocks(300)
    settle()

    run.refresh_from_db()
    signal.refresh_from_db()
    assert (run.status, run.outcome) == (RunStatus.SUCCEEDED, outcome)
    assert (signal.consumed_at is None) is (outcome == "late")


def test_late_signal_does_not_hide_the_timeout(waiting, settle, all_clocks):
    run = waiting(2)

    all_clocks(TIMEOUT + 1)
    _send(run)
    settle()

    run.refresh_from_db()
    assert (run.status, run.error_code) == (RunStatus.FAILED, "SIGNAL_TIMEOUT")


def test_oldest_signal_in_time_is_taken(waiting, settle, all_clocks):
    run = waiting(2, on_timeout="late")

    for by, seconds in (("Ann", 30), ("Bob", 10), ("Cid", 30)):
        all_clocks(seconds)
        _send(run, by)
    settle()

    run.refresh_from_db()
    assert run.output == {"by": "Ann"}
    assert FlowSignal.objects.filter(consumed_at__isnull=True).count() == 2


def test_signal_too_late_for_one_wait_is_there_for_the_next(waiting, settle, all_clocks):
    run = waiting(2, on_timeout="again")

    all_clocks(TIMEOUT + 1)
    _send(run)
    settle()

    run.refresh_from_db()
    assert (run.status, run.outcome) == (RunStatus.SUCCEEDED, "in_time")


def test_worker_with_a_slow_clock_waits_for_the_deadline(waiting, settle, all_clocks):
    """The signal was saved after the deadline by a clock that is ahead. The run must not wake up
    again and again until the worker gets there."""
    run = waiting(2, on_timeout="late")
    _send(run)
    FlowSignal.objects.update(received_at=run.wait_deadline)

    settle()

    run = FlowRun.objects.get(pk=run.pk)
    assert (run.status, run.resume_at) == (RunStatus.WAITING, run.wait_deadline)
