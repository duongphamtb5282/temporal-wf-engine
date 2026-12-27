import pytest

from rule_engine.engine.scheduler import run_until_idle
from rule_engine.errors import (
    ContractMismatch,
    IdempotencyConflict,
    InvalidInput,
    InvalidMode,
    PermissionDenied,
)
from rule_engine.models import FlowStepRun, RunStatus, StepKind, StepStatus

from . import actions

ORDER = {
    "input": {
        "fields": [
            {"name": "sku", "type": "string", "required": True},
            {"name": "quantity", "type": "integer", "required": True, "min": 1},
            {"name": "price", "type": "decimal", "required": True},
        ]
    },
    "output": {"total": "$.vars.total", "reservation": "$.vars.reservation_id"},
    "start": "reserve",
    "steps": {
        "reserve": {
            "type": "action",
            "action": "test.reserve",
            "with": {"sku": "$.input.sku", "quantity": "$.input.quantity"},
            "save": {"reservation_id": "$.response.reservation_id"},
            "on_error": {"OUT_OF_STOCK": "sold_out"},
            "compensate": {
                "type": "action",
                "action": "test.release",
                "with": {"reservation_id": "$.vars.reservation_id"},
            },
            "next": "price",
        },
        "price": {"type": "compute", "set": {"total": "price * quantity"}, "next": "big"},
        "big": {
            "type": "decision",
            "cases": [{"when": {"var": "total", "op": "gt", "value": 100}, "goto": "review"}],
            "default": "done",
        },
        "review": {"type": "end", "outcome": "needs_review"},
        "done": {"type": "end", "outcome": "approved"},
        "sold_out": {"type": "end", "outcome": "rejected", "error_code": "OUT_OF_STOCK"},
    },
}


def test_runs_inline_and_returns_output(make_flow, start):
    flow = make_flow(ORDER)

    run = start(flow, {"sku": "abc", "quantity": 2, "price": "10.50"})

    assert run.status == RunStatus.SUCCEEDED
    assert run.outcome == "approved"
    assert run.output == {"total": 21, "reservation": "res-abc"}
    assert actions.CALLS == [("reserve", "abc")]


def test_decision_routes_to_second_outcome(make_flow, start):
    flow = make_flow(ORDER)

    run = start(flow, {"sku": "abc", "quantity": 20, "price": "10"})

    assert run.outcome == "needs_review"


def test_action_error_without_compensation_fails_run(make_flow, start):
    flow = make_flow(ORDER)

    run = start(flow, {"sku": "none", "quantity": 1, "price": "1"})

    assert run.status == RunStatus.FAILED
    assert run.error_code == "OUT_OF_STOCK"
    assert run.failed_step == "sold_out"
    assert actions.CALLS == []


def test_failure_after_a_step_compensates_in_reverse(make_flow, start):
    definition = {
        **ORDER,
        "steps": {
            **ORDER["steps"],
            "price": {"type": "compute", "set": {"total": "price / 0"}, "next": "big"},
        },
    }
    flow = make_flow(definition)

    run = start(flow, {"sku": "abc", "quantity": 1, "price": "1"})
    run_until_idle()
    run.refresh_from_db()

    assert run.status == RunStatus.COMPENSATED
    assert run.error_code == "EXPRESSION_ERROR"
    assert actions.CALLS == [("reserve", "abc"), ("release", "res-abc")]
    compensation = FlowStepRun.objects.get(run=run, kind=StepKind.COMPENSATION)
    assert compensation.step_key == "reserve"
    assert compensation.status == StepStatus.SUCCEEDED


def test_invalid_input_lists_each_field(make_flow, start):
    flow = make_flow(ORDER)

    with pytest.raises(InvalidInput) as error:
        start(flow, {"sku": "abc", "quantity": 0, "price": "1"})

    assert [item["field"] for item in error.value.errors] == ["quantity"]


def test_unknown_input_field_is_rejected(make_flow, start):
    flow = make_flow(ORDER)

    with pytest.raises(InvalidInput) as error:
        start(flow, {"sku": "a", "quantity": 1, "price": "1", "extra": 1})

    assert [item["field"] for item in error.value.errors] == ["extra"]


def test_run_permission_is_enforced(make_flow, start, principal):
    flow = make_flow(ORDER, run_permission="flows.admin")

    with pytest.raises(PermissionDenied):
        start(flow, {"sku": "a", "quantity": 1, "price": "1"})


def test_idempotency_key_returns_same_run(make_flow, start):
    flow = make_flow(ORDER)
    data = {"sku": "abc", "quantity": 1, "price": "1"}

    first = start(flow, data, idempotency_key="k1")
    second = start(flow, data, idempotency_key="k1")

    assert second.pk == first.pk
    assert actions.CALLS == [("reserve", "abc")]


def test_idempotency_key_with_other_input_conflicts(make_flow, start):
    flow = make_flow(ORDER)
    start(flow, {"sku": "abc", "quantity": 1, "price": "1"}, idempotency_key="k1")

    with pytest.raises(IdempotencyConflict):
        start(flow, {"sku": "abc", "quantity": 2, "price": "1"}, idempotency_key="k1")


def test_contract_mismatch(make_flow, start):
    flow = make_flow(ORDER)

    with pytest.raises(ContractMismatch):
        start(flow, {"sku": "a", "quantity": 1, "price": "1"}, contract_major=9)


def test_sync_mode_refused_for_async_flow(make_flow, start, connector):
    flow = make_flow(
        {
            "start": "wait",
            "steps": {
                "wait": {"type": "delay", "seconds": 5, "next": "e"},
                "e": {"type": "end", "outcome": "done"},
            },
        }
    )

    with pytest.raises(InvalidMode):
        start(flow, {}, mode="sync")
