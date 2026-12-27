import pytest
from pydantic import ValidationError

from flow_core.domain.schema.definition import parse_definition
from flow_core.models import FlowRun, FlowSecret, RunStatus

from . import actions
from .fakes import FakeSender, json_response
from .test_fanout import _parallel


def _one_action(action_name, **extra):
    return {
        "output": {"id": "$.vars.rid"},
        "start": "a",
        "steps": {
            "a": {
                "type": "action",
                "action": action_name,
                "with": {"sku": "s1", "quantity": 1},
                "save": {"rid": "$.response.reservation_id"},
                "next": "done",
                **extra,
            },
            "done": {"type": "end", "outcome": "ok"},
        },
    }


@pytest.mark.parametrize(
    ("_case", "action_name", "expected_id", "expected_call"),
    [
        ("method_taking_data", "inventory.check", "chk-s1", ("check", "s1")),
        ("method_taking_context_and_data", "inventory.hold", "hold-s1", ("hold", "a", "s1")),
    ],
)
def test_registered_class_methods_run_as_actions(
    make_flow, start, _case, action_name, expected_id, expected_call
):
    flow = make_flow(_one_action(action_name))

    run = start(flow, {})

    assert run.status == RunStatus.SUCCEEDED
    assert run.output == {"id": expected_id}
    assert actions.CALLS == [expected_call]


def test_unlisted_method_is_not_an_action(make_flow):
    with pytest.raises(Exception, match="action not registered: inventory.__init__"):
        make_flow(_one_action("inventory.__init__"))


def test_join_without_timeout_gets_the_default(
    connector, make_flow, start, settle, time_travel, settings
):
    settings.RULE_ENGINE_DEFAULT_JOIN_TIMEOUT_SECONDS = 60
    definition = _parallel()
    definition["steps"]["b1"] = {"type": "delay", "seconds": 99999, "next": "end_b"}
    flow = make_flow(definition)
    FakeSender.push(json_response(200, {"v": 1}))

    run = start(flow, {})
    settle()
    time_travel(61)
    settle()
    run.refresh_from_db()

    assert run.status == RunStatus.FAILED
    assert run.error_code == "JOIN_TIMEOUT"


def test_action_over_its_timeout_fails_and_rolls_back(make_flow, start):
    definition = _one_action("test.slow")
    definition["steps"]["a"].pop("with")
    definition["steps"]["a"].pop("save")
    definition["output"] = {}
    flow = make_flow(definition)

    run = start(flow, {})

    assert run.status == RunStatus.FAILED
    assert run.error_code == "ACTION_TIMEOUT"
    assert run.error_category == "UNAVAILABLE"
    assert FlowSecret.objects.filter(name="written-by-slow").exists() is False


def test_detached_action_runs_as_a_child_and_parent_continues(make_flow, start, settle):
    flow = make_flow(_one_action("test.reserve", save={}, detach=True) | {"output": {}})

    run = start(flow, {})
    run.refresh_from_db()
    assert run.status == RunStatus.PENDING
    settle()
    run.refresh_from_db()
    child = FlowRun.objects.get(parent_run=run)

    assert run.status == RunStatus.SUCCEEDED
    assert run.outcome == "ok"
    assert child.status == RunStatus.SUCCEEDED
    assert child.outcome == "detached_done"
    assert child.detached_step == "a"
    assert actions.CALLS == [("reserve", "s1")]


def test_detached_request_failure_does_not_fail_the_parent(connector, make_flow, start, settle):
    definition = {
        "start": "ping",
        "steps": {
            "ping": {
                "type": "request",
                "connector": "shop",
                "kind": "rest",
                "method": "POST",
                "path": "/api/notify",
                "body": {"x": 1},
                "detach": True,
                "next": "done",
            },
            "done": {"type": "end", "outcome": "ok"},
        },
    }
    flow = make_flow(definition)
    FakeSender.default = json_response(500, {})

    run = start(flow, {})
    settle()
    run.refresh_from_db()
    child = FlowRun.objects.get(parent_run=run)

    assert run.status == RunStatus.SUCCEEDED
    assert child.status == RunStatus.FAILED
    assert child.error_code == "HTTP_500"
    assert len(FakeSender.calls) == 1


@pytest.mark.parametrize(
    ("_case", "extra"),
    [
        ("save", {"save": {"x": "$.response.reservation_id"}}),
        ("on_error", {"on_error": "done"}),
    ],
)
def test_detached_step_rejects_result_handling(_case, extra):
    definition = _one_action("test.reserve", detach=True, **extra)

    with pytest.raises(ValidationError, match="a detached step cannot use"):
        parse_definition(definition)
