from rule_engine.engine.scheduler import process_due
from rule_engine.models import BranchStatus, FlowBranchRun, FlowStepRun, RunStatus, StepKind

from . import actions
from .fakes import FakeSender, json_response


def _call(path, next_step, save=None, on_error=None, compensate=None):
    step = {
        "type": "request",
        "connector": "shop",
        "kind": "rest",
        "method": "GET",
        "path": path,
        "save": save or {},
        "next": next_step,
    }
    if on_error:
        step["on_error"] = on_error
    if compensate:
        step["compensate"] = compensate
    return step


def _parallel(policy="all", **join):
    return {
        "start": "fork",
        "output": {"results": "$.vars.fork"},
        "steps": {
            "fork": {
                "type": "parallel",
                "branches": {"a": {"start": "a1"}, "b": {"start": "b1"}},
                "join": {"policy": policy, **join},
                "next": "done",
            },
            "a1": _call("/api/a", "end_a", {"value": "$.response.body.v"}),
            "b1": _call("/api/b", "end_b", {"value": "$.response.body.v"}),
            "end_a": {"type": "branch_end"},
            "end_b": {"type": "branch_end"},
            "done": {"type": "end", "outcome": "ok"},
        },
    }


def test_parallel_branches_join_and_expose_results(connector, make_flow, start, settle):
    flow = make_flow(_parallel())
    FakeSender.push(json_response(200, {"v": 1}))
    FakeSender.push(json_response(200, {"v": 2}))

    run = start(flow, {})
    settle()
    run.refresh_from_db()

    assert run.status == RunStatus.SUCCEEDED
    assert run.output == {
        "results": {
            "a": {"status": "succeeded", "error_code": "", "vars": {"value": 1}},
            "b": {"status": "succeeded", "error_code": "", "vars": {"value": 2}},
        }
    }


def test_all_policy_fails_when_a_branch_fails(connector, make_flow, start, settle):
    flow = make_flow(_parallel())
    FakeSender.push(json_response(200, {"v": 1}))
    FakeSender.push(json_response(404, {}))

    run = start(flow, {})
    settle()
    run.refresh_from_db()

    assert run.status == RunStatus.FAILED
    assert run.error_code == "HTTP_404"
    assert run.failed_step == "fork"


def test_all_settled_continues_despite_failures(connector, make_flow, start, settle):
    flow = make_flow(_parallel("all_settled"))
    FakeSender.push(json_response(200, {"v": 1}))
    FakeSender.push(json_response(404, {}))

    run = start(flow, {})
    settle()
    run.refresh_from_db()

    statuses = {key: value["status"] for key, value in run.output["results"].items()}
    assert run.status == RunStatus.SUCCEEDED
    assert statuses == {"a": "succeeded", "b": "failed"}


def test_any_policy_succeeds_on_first_success(connector, make_flow, start, settle):
    flow = make_flow(_parallel("any"))
    FakeSender.push(json_response(500, {}))
    FakeSender.push(json_response(200, {"v": 2}))

    run = start(flow, {})
    settle()
    run.refresh_from_db()

    assert run.status == RunStatus.SUCCEEDED


def test_join_timeout_fails_the_run(connector, make_flow, start, settle, time_travel):
    definition = _parallel(timeout_seconds=60)
    definition["steps"]["b1"] = {"type": "delay", "seconds": 3600, "next": "end_b"}
    flow = make_flow(definition)
    FakeSender.push(json_response(200, {"v": 1}))

    run = start(flow, {})
    settle()
    time_travel(61)
    settle()
    run.refresh_from_db()

    assert run.status == RunStatus.FAILED
    assert run.error_code == "JOIN_TIMEOUT"
    waiting = FlowBranchRun.objects.get(run=run, branch_key="b")
    assert waiting.status == BranchStatus.CANCELLED


def test_for_each_respects_concurrency_and_collects_results(connector, make_flow, start, settle):
    definition = {
        "input": {"fields": [{"name": "ids", "type": "list", "required": True}]},
        "output": {"results": "$.vars.each"},
        "start": "each",
        "steps": {
            "each": {
                "type": "for_each",
                "items": "$.input.ids",
                "item_var": "item",
                "max_items": 5,
                "concurrency": 2,
                "body": {"start": "fetch"},
                "next": "done",
            },
            "fetch": {
                "type": "request",
                "connector": "shop",
                "kind": "rest",
                "method": "GET",
                "path": "/api/items/{id}",
                "path_params": {"id": "$.vars.item"},
                "save": {"v": "$.response.body.v"},
                "next": "leave",
            },
            "leave": {"type": "branch_end"},
            "done": {"type": "end", "outcome": "ok"},
        },
    }
    flow = make_flow(definition)
    FakeSender.default = json_response(200, {"v": "x"})

    run = start(flow, {"ids": ["a", "b", "c"]})
    process_due()
    held = list(
        FlowBranchRun.objects.filter(run=run)
        .order_by("item_index")
        .values_list("status", flat=True)
    )
    settle()
    run.refresh_from_db()

    assert held == [BranchStatus.PENDING, BranchStatus.PENDING, BranchStatus.HELD]
    assert run.status == RunStatus.SUCCEEDED
    assert [entry["index"] for entry in run.output["results"]] == [0, 1, 2]
    assert [call.url.rsplit("/", 1)[1] for call in FakeSender.calls] == ["a", "b", "c"]


def test_for_each_limit_is_enforced(connector, make_flow, start, settle):
    definition = {
        "input": {"fields": [{"name": "ids", "type": "list", "required": True}]},
        "start": "each",
        "steps": {
            "each": {
                "type": "for_each",
                "items": "$.input.ids",
                "item_var": "item",
                "max_items": 1,
                "concurrency": 1,
                "body": {"start": "leave"},
                "next": "done",
            },
            "leave": {"type": "branch_end"},
            "done": {"type": "end", "outcome": "ok"},
        },
    }
    flow = make_flow(definition)

    run = start(flow, {"ids": [1, 2]})
    settle()
    run.refresh_from_db()

    assert run.status == RunStatus.FAILED
    assert run.error_code == "FOR_EACH_LIMIT"


def test_failure_waits_for_branches_then_compensates_completed_steps(
    connector, make_flow, start, settle
):
    release = {
        "type": "action",
        "action": "test.release",
        "with": {"reservation_id": "res-a"},
    }
    definition = _parallel()
    definition["steps"]["a1"] = {
        "type": "action",
        "action": "test.reserve",
        "with": {"sku": "a", "quantity": 1},
        "compensate": release,
        "next": "end_a",
    }
    flow = make_flow(definition)
    FakeSender.push(json_response(500, {}))

    run = start(flow, {})
    settle()
    run.refresh_from_db()

    assert run.status == RunStatus.COMPENSATED
    assert actions.CALLS == [("reserve", "a"), ("release", "res-a")]
    compensation = FlowStepRun.objects.get(run=run, kind=StepKind.COMPENSATION)
    assert compensation.branch_key == "fork:a"
