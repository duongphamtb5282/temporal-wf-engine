from datetime import timedelta

import pytest

from rule_engine import clock
from rule_engine.engine import service
from rule_engine.engine.runner import Cursor, StaleClaim, _claim_run, _fenced, advance_run
from rule_engine.errors import InvalidInput, InvalidSignal, PermissionDenied
from rule_engine.models import FlowRun, FlowSignal, RunStatus
from rule_engine.principal import Principal
from rule_engine.schema.definition import parse_definition

APPROVER = Principal(kind="user", id="9", permissions=frozenset({"flows.approve"}))


def _approval(timeout=None):
    step = {
        "type": "await_signal",
        "signal": "approval",
        "payload": {
            "fields": [
                {"name": "approved", "type": "boolean", "required": True},
                {"name": "note", "type": "string"},
            ]
        },
        "send_permission": "flows.approve",
        "save": {"approved": "$.response.approved"},
        "next": "check",
    }
    steps_extra = {}
    if timeout:
        step.update(timeout_seconds=timeout, on_timeout="expired")
        steps_extra["expired"] = {"type": "end", "outcome": "expired"}
    return {
        "output": {"approved": "$.vars.approved"},
        "start": "wait",
        "steps": {
            "wait": step,
            "check": {
                "type": "decision",
                "cases": [{"when": {"var": "approved", "op": "eq", "value": True}, "goto": "yes"}],
                "default": "no",
            },
            "yes": {"type": "end", "outcome": "approved"},
            "no": {"type": "end", "outcome": "declined"},
            **steps_extra,
        },
    }


def test_run_waits_then_resumes_on_signal(make_flow, start, settle, scope):
    flow = make_flow(_approval())
    run = start(flow, {})
    settle()
    run.refresh_from_db()
    assert run.status == RunStatus.WAITING
    assert run.awaiting_signal == "approval"

    service.send_signal(scope, run.pk, "approval", {"approved": True}, principal=APPROVER)
    settle()
    run.refresh_from_db()

    assert run.status == RunStatus.SUCCEEDED
    assert run.outcome == "approved"


def test_signal_sent_before_the_wait_is_buffered(make_flow, start, settle, scope):
    flow = make_flow(_approval())
    run = start(flow, {})
    service.send_signal(scope, run.pk, "approval", {"approved": False}, principal=APPROVER)

    settle()
    run.refresh_from_db()

    assert run.outcome == "declined"


def test_duplicate_signal_is_deduplicated(make_flow, start, scope):
    flow = make_flow(_approval())
    run = start(flow, {})

    first = service.send_signal(
        scope, run.pk, "approval", {"approved": True}, principal=APPROVER, dedupe_key="d1"
    )
    second = service.send_signal(
        scope, run.pk, "approval", {"approved": True}, principal=APPROVER, dedupe_key="d1"
    )

    assert second.pk == first.pk
    assert FlowSignal.objects.filter(run=run).count() == 1


def test_signal_needs_permission(make_flow, start, scope, principal):
    flow = make_flow(_approval())
    run = start(flow, {})

    with pytest.raises(PermissionDenied):
        service.send_signal(scope, run.pk, "approval", {"approved": True}, principal=principal)

    assert FlowSignal.objects.exists() is False


def test_signal_payload_is_validated(make_flow, start, scope):
    flow = make_flow(_approval())
    run = start(flow, {})

    with pytest.raises(InvalidInput) as error:
        service.send_signal(scope, run.pk, "approval", {"approved": "yes"}, principal=APPROVER)

    assert [item["field"] for item in error.value.errors] == ["approved"]
    assert FlowSignal.objects.exists() is False


def test_unknown_signal_is_rejected(make_flow, start, scope):
    flow = make_flow(_approval())
    run = start(flow, {})

    with pytest.raises(InvalidSignal):
        service.send_signal(scope, run.pk, "other", {}, principal=APPROVER)


def test_wait_times_out_to_the_timeout_step(make_flow, start, settle, time_travel):
    flow = make_flow(_approval(timeout=60))
    run = start(flow, {})
    settle()

    time_travel(61)
    settle()
    run.refresh_from_db()

    assert run.status == RunStatus.SUCCEEDED
    assert run.outcome == "expired"


def test_delay_resumes_only_after_the_time(make_flow, start, settle, time_travel):
    flow = make_flow(
        {
            "start": "pause",
            "steps": {
                "pause": {"type": "delay", "seconds": 600, "next": "e"},
                "e": {"type": "end", "outcome": "done"},
            },
        }
    )
    run = start(flow, {})
    settle()
    run.refresh_from_db()
    assert run.status == RunStatus.WAITING

    time_travel(601)
    settle()
    run.refresh_from_db()

    assert run.status == RunStatus.SUCCEEDED


def test_run_deadline_fails_a_waiting_run(make_flow, start, settle, time_travel):
    definition = _approval()
    definition["limits"] = {"deadline_seconds": 120}
    flow = make_flow(definition)
    run = start(flow, {})
    settle()

    time_travel(121)
    settle()
    run.refresh_from_db()

    assert run.status == RunStatus.FAILED
    assert run.error_code == "RUN_DEADLINE_EXCEEDED"


def test_stale_running_run_is_reclaimed(make_flow, start, time_travel):
    flow = make_flow(
        {
            "start": "pause",
            "steps": {
                "pause": {"type": "delay", "seconds": 0, "next": "e"},
                "e": {"type": "end", "outcome": "done"},
            },
        }
    )
    run = start(flow, {}, mode="async")
    FlowRun.objects.filter(pk=run.pk).update(
        status=RunStatus.RUNNING,
        resume_at=None,
        heartbeat_at=clock.now() - timedelta(hours=1),
        claim_epoch=4,
    )

    assert advance_run(run.pk) is True
    run.refresh_from_db()

    assert run.status == RunStatus.SUCCEEDED
    assert run.claim_epoch == 5
    assert run.requeues == 1


def test_worker_that_lost_its_claim_cannot_write(make_flow, start):
    flow = make_flow(
        {
            "start": "pause",
            "steps": {
                "pause": {"type": "delay", "seconds": 0, "next": "e"},
                "e": {"type": "end", "outcome": "done"},
            },
        }
    )
    run = start(flow, {}, mode="async")
    claimed = _claim_run(run.pk)
    cursor = Cursor(
        run=claimed,
        branch=None,
        defn=parse_definition(claimed.version.definition),
        step_key=claimed.current_step,
        attempt=1,
        vars={},
        epoch=claimed.claim_epoch,
        principal=Principal(kind="", id=""),
    )
    FlowRun.objects.filter(pk=run.pk).update(claim_epoch=claimed.claim_epoch + 1)

    with pytest.raises(StaleClaim):
        _fenced(cursor, current_step="e")

    run.refresh_from_db()
    assert run.current_step == "pause"
