"""Admission control and operator cancellation."""

import json

import pytest
from django.test.utils import override_settings

from rule_engine.engine import service
from rule_engine.errors import FlowErrorCode, NotCancellable, Overloaded, PermissionDenied
from rule_engine.models import ControlAction, FlowControlEvent, FlowRun, RunStatus
from rule_engine.principal import Principal

from . import actions

OPERATOR = Principal(kind="user", id="3", permissions=frozenset({"rule_engine.operate"}))
REASON = "customer withdrew the order"


def _waiting_flow():
    return {
        "output": {},
        "start": "wait",
        "steps": {
            "wait": {
                "type": "await_signal",
                "signal": "approval",
                "payload": {"fields": []},
                "send_permission": "",
                "next": "done",
            },
            "done": {"type": "end", "outcome": "approved"},
        },
    }


def _call(client, method, url, data=None, token="operator"):
    headers = {"Authorization": f"Bearer {token}"}
    kwargs = {"headers": headers}
    if data is not None:
        kwargs.update(data=json.dumps(data), content_type="application/json")
    return getattr(client, method)(url, **kwargs)


def test_cancel_wakes_a_waiting_run_and_fails_it(make_flow, start, settle, scope):
    flow = make_flow(_waiting_flow())
    run = start(flow, {})
    settle()
    run.refresh_from_db(fields=("status",))
    assert run.status == RunStatus.WAITING

    service.cancel_run(scope, run.pk, principal=OPERATOR, reason=REASON)
    settle()

    run.refresh_from_db(fields=("status", "error_code", "failed_step", "finished_at"))
    assert run.status == RunStatus.FAILED
    assert run.error_code == "RUN_CANCELLED"
    assert run.failed_step == "wait"
    assert run.finished_at is not None
    event = FlowControlEvent.objects.get(run_id=run.pk)
    assert event.action == ControlAction.CANCEL
    assert event.actor_kind == OPERATOR.kind
    assert event.actor_id == OPERATOR.id
    assert event.reason == REASON
    assert event.status_before == RunStatus.WAITING
    assert event.trace_id == run.trace_id


def test_cancel_requires_the_operate_permission(make_flow, start, settle, scope):
    flow = make_flow(_waiting_flow())
    run = start(flow, {})
    settle()
    nobody = Principal(kind="user", id="9", permissions=frozenset({"flows.run"}))

    with pytest.raises(PermissionDenied):
        service.cancel_run(scope, run.pk, principal=nobody)

    run.refresh_from_db(fields=("status", "cancel_requested"))
    assert run.status == RunStatus.WAITING
    assert run.cancel_requested is False
    assert FlowControlEvent.objects.exists() is False


def test_cancel_refuses_a_finished_run(make_flow, start, scope):
    flow = make_flow(
        {"output": {}, "start": "done", "steps": {"done": {"type": "end", "outcome": "ok"}}}
    )
    run = start(flow, {})
    assert run.status == RunStatus.SUCCEEDED

    with pytest.raises(NotCancellable) as error:
        service.cancel_run(scope, run.pk, principal=OPERATOR)

    assert error.value.message == "The run has finished."
    assert FlowControlEvent.objects.exists() is False


def test_cancel_of_another_scope_is_not_found(make_flow, start, settle):
    flow = make_flow(_waiting_flow())
    run = start(flow, {})
    settle()

    with pytest.raises(service.FlowNotFound):
        service.cancel_run("other", run.pk, principal=OPERATOR)

    assert FlowControlEvent.objects.exists() is False


def test_cancel_endpoint_and_trace_show_the_control_event(client, make_flow, start, settle):
    flow = make_flow(_waiting_flow())
    run = start(flow, {})
    settle()

    response = _call(client, "post", f"/flows/runs/{run.pk}/cancel/", {"reason": REASON})
    settle()

    assert response.status_code == 202
    assert response.json()["run"]["cancel_requested"] is True
    trace = _call(client, "get", f"/flows/runs/{run.pk}/trace/", token="staff").json()
    assert trace["run"]["status"] == RunStatus.FAILED
    assert trace["run"]["error_code"] == "RUN_CANCELLED"
    assert [
        (event["action"], event["actor_id"], event["reason"]) for event in trace["control_events"]
    ] == [(ControlAction.CANCEL.value, OPERATOR.id, REASON)]


def test_cancel_endpoint_forbids_a_viewer(client, make_flow, start, settle):
    flow = make_flow(_waiting_flow())
    run = start(flow, {})
    settle()

    response = _call(client, "post", f"/flows/runs/{run.pk}/cancel/", {}, token="viewer")

    assert response.status_code == 403
    assert response.json()["error"]["code"] == FlowErrorCode.FORBIDDEN.value
    run.refresh_from_db(fields=("status", "cancel_requested"))
    assert run.status == RunStatus.WAITING
    assert run.cancel_requested is False
    assert FlowControlEvent.objects.exists() is False


@override_settings(RULE_ENGINE_MAX_PENDING_RUNS_PER_SCOPE=2, RULE_ENGINE_RETRY_AFTER_SECONDS=7)
def test_async_start_is_refused_when_too_many_runs_are_pending(client, make_flow, start):
    flow = make_flow(_waiting_flow())
    start(flow, {})
    start(flow, {})
    assert FlowRun.objects.filter(status=RunStatus.PENDING).count() == 2

    with pytest.raises(Overloaded) as error:
        start(flow, {})
    response = _call(
        client, "post", f"/flows/flows/{flow.slug}/runs/", {"input": {}}, token="viewer"
    )

    assert error.value.retry_after == 7
    assert response.status_code == 429
    assert response.json()["error"]["code"] == FlowErrorCode.OVERLOADED.value
    assert response["Retry-After"] == "7"
    assert FlowRun.objects.count() == 2


@override_settings(RULE_ENGINE_MAX_PENDING_RUNS_PER_SCOPE=1)
def test_synchronous_flows_are_not_limited(make_flow, start):
    flow = make_flow(
        {"output": {}, "start": "done", "steps": {"done": {"type": "end", "outcome": "ok"}}}
    )

    runs = [start(flow, {}) for _ in range(3)]

    assert [run.status for run in runs] == [RunStatus.SUCCEEDED] * 3


@override_settings(RULE_ENGINE_MAX_PENDING_RUNS_PER_SCOPE=0)
def test_zero_turns_admission_control_off(make_flow, start):
    flow = make_flow(_waiting_flow())

    runs = [start(flow, {}) for _ in range(3)]

    assert [run.status for run in runs] == [RunStatus.PENDING] * 3


def test_cancel_rolls_back_completed_steps(make_flow, start, settle, scope):
    definition = {
        "output": {},
        "start": "reserve",
        "steps": {
            "reserve": {
                "type": "action",
                "action": "test.reserve",
                "with": {"sku": "abc", "quantity": 1},
                "save": {"reservation_id": "$.response.reservation_id"},
                "compensate": {
                    "type": "action",
                    "action": "test.release",
                    "with": {"reservation_id": "$.vars.reservation_id"},
                },
                "next": "wait",
            },
            "wait": {
                "type": "await_signal",
                "signal": "approval",
                "payload": {"fields": []},
                "send_permission": "",
                "next": "done",
            },
            "done": {"type": "end", "outcome": "approved"},
        },
    }
    flow = make_flow(definition)
    run = start(flow, {})
    settle()
    assert actions.CALLS == [("reserve", "abc")]

    service.cancel_run(scope, run.pk, principal=OPERATOR)
    settle()

    run.refresh_from_db(fields=("status", "error_code"))
    assert run.status == RunStatus.COMPENSATED
    assert run.error_code == "RUN_CANCELLED"
    assert actions.CALLS == [("reserve", "abc"), ("release", "res-abc")]


def test_cancel_stops_a_pending_run_before_it_starts(make_flow, start, settle, scope):
    flow = make_flow(_waiting_flow())
    run = start(flow, {})
    assert run.status == RunStatus.PENDING

    service.cancel_run(scope, run.pk, principal=OPERATOR)
    settle()

    run.refresh_from_db(fields=("status", "error_code", "current_step"))
    assert run.status == RunStatus.FAILED
    assert run.error_code == "RUN_CANCELLED"
    assert run.current_step == "wait"
