"""The same engine runs unrelated domains with no engine change: only flows, a connector and
data differ. These are the two shapes the design targets (commerce and health care)."""

from rule_engine.models import FlowRun, FlowStepRun, RunStatus
from rule_engine.views import serialize_run

from .fakes import FakeSender, json_response


def _request(method, path, next_step, *, save=None, body=None, path_params=None, **extra):
    step = {
        "type": "request",
        "connector": "shop",
        "kind": "rest",
        "method": method,
        "path": path,
        "save": save or {},
        "next": next_step,
        **extra,
    }
    if body is not None:
        step["body"] = body
    if path_params:
        step["path_params"] = path_params
    return step


def _order_flow():
    """Commerce: score the order, branch on risk, then price and tax in parallel."""
    return {
        "input": {
            "fields": [
                {"name": "order_id", "type": "string", "required": True},
                {"name": "amount", "type": "decimal", "required": True},
            ]
        },
        "output": {"decision": "$.vars.decision", "tax": "$.vars.checkout.tax.vars.tax"},
        "start": "risk",
        "steps": {
            "risk": _request(
                "GET",
                "/api/risk/{id}",
                "route",
                save={"score": "$.response.body.score"},
                path_params={"id": "$.input.order_id"},
            ),
            "route": {
                "type": "decision",
                "cases": [{"when": {"var": "score", "op": "gt", "value": 80}, "goto": "review"}],
                "default": "checkout",
            },
            "review": {"type": "compute", "set": {"decision": "'manual_review'"}, "next": "held"},
            "held": {"type": "end", "outcome": "manual_review"},
            "checkout": {
                "type": "parallel",
                "branches": {"tax": {"start": "tax"}, "stock": {"start": "stock"}},
                "join": {"policy": "all"},
                "next": "approve",
            },
            "tax": _request("GET", "/api/tax", "tax_end", save={"tax": "$.response.body.tax"}),
            "tax_end": {"type": "branch_end"},
            "stock": _request(
                "POST", "/api/stock/hold", "stock_end", body={"order": "$.input.order_id"}
            ),
            "stock_end": {"type": "branch_end"},
            "approve": {"type": "compute", "set": {"decision": "'approved'"}, "next": "done"},
            "done": {"type": "end", "outcome": "approved"},
        },
    }


def _eligibility_flow():
    """Health care: one payer call that is rate limited, a coverage rule, and Decimal money."""
    return {
        "input": {
            "fields": [
                {"name": "patient_id", "type": "string", "required": True, "sensitive": True},
                {"name": "charge", "type": "decimal", "required": True},
            ]
        },
        "output": {"patient_owes": "$.vars.patient_owes", "coverage_pct": "$.vars.coverage_pct"},
        "start": "eligibility",
        "steps": {
            "eligibility": _request(
                "POST",
                "/api/eligibility",
                "price",
                body={"patient": "$.input.patient_id"},
                idempotent=True,
                save={"coverage_pct": "$.response.body.coverage_pct"},
                retry={"max_attempts": 3, "initial_delay_seconds": 0, "jitter": 0},
            ),
            "price": {
                "type": "compute",
                "set": {"patient_owes": "round(charge * (100 - coverage_pct) / 100, 2)"},
                "next": "done",
            },
            "done": {"type": "end", "outcome": "estimated"},
        },
    }


def test_commerce_order_flow_runs_unchanged(connector, make_flow, start, settle):
    flow = make_flow(_order_flow())
    FakeSender.push(json_response(200, {"score": 12}))
    FakeSender.push(json_response(200, {"tax": 4}))
    FakeSender.push(json_response(200, {}))

    run = start(flow, {"order_id": "o-1", "amount": "50.00"})
    settle()
    run.refresh_from_db()

    assert run.status == RunStatus.SUCCEEDED
    assert run.outcome == "approved"
    assert run.output["tax"] == 4
    assert run.output["decision"] == "approved"


def test_commerce_high_risk_order_goes_to_review(connector, make_flow, start, settle):
    flow = make_flow(_order_flow())
    FakeSender.push(json_response(200, {"score": 95}))

    run = start(flow, {"order_id": "o-2", "amount": "50.00"})
    settle()
    run.refresh_from_db()

    assert run.outcome == "manual_review"
    assert run.output["decision"] == "manual_review"


def test_health_care_eligibility_flow_retries_and_masks_the_patient(
    connector, make_flow, start, settle, time_travel
):
    flow = make_flow(_eligibility_flow())
    FakeSender.push(json_response(429, {}, headers={"retry-after": "0"}))
    FakeSender.push(json_response(200, {"coverage_pct": 80}))

    run = start(flow, {"patient_id": "pat-123", "charge": "200.00"})
    settle()
    run.refresh_from_db()

    assert run.status == RunStatus.SUCCEEDED
    assert run.output["patient_owes"] == 40
    assert FlowStepRun.objects.filter(run=run, step_key="eligibility").count() == 2
    stored = FlowRun.objects.select_related("flow", "version").get(pk=run.pk)
    assert serialize_run(stored)["input"]["patient_id"] == "***"
    assert "pat-123" not in str(stored.vars)
