"""After a step marked ``no_return`` nothing is undone (AD-33, ADR 0052)."""

import json
import random
import threading
import time
from collections import deque
from urllib.parse import urlsplit

import pytest
from django.db import connection
from pydantic import ValidationError

from flow_common.errors import FlowErrorCode, NotCancellable, PublishError
from flow_core.domain.schema.definition import parse_definition
from flow_core.execution import service
from flow_core.models import (
    BranchStatus,
    FlowControlEvent,
    FlowRun,
    ReceiptState,
    RunStatus,
    StepKind,
)
from flow_integrations.http import request_step
from flow_legacy import runner

from . import actions, hooks
from .conftest import WorkerDied
from .fakes import FakeSender, HttpNetworkError, HttpTimeout, json_response
from .flows import with_declared_undo
from .second_person import publish

OK = json_response(200, {"id": 81})
DOWN = json_response(503, {})
REFUSED = json_response(422, {})
TIMEOUT = HttpTimeout("x")
STALE_SECONDS = 301
RETRY_SECONDS = 10
UNDONE = ["undo/charge", "undo/reserve"]


def _post(name, **extra):
    return {
        "type": "request",
        "connector": "shop",
        "kind": "rest",
        "method": "POST",
        "path": f"/api/{name}",
        **extra,
    }


def _undoable(name, next_step):
    return _post(name, next=next_step, compensate=_post(f"undo/{name}"))


SHIP = _post("ship", next="receipt", confirm={"path": "/api/ask"}, no_return=True)


def _flow(ship=SHIP, **receipt):
    """Reserve the stock, charge the card, ship (final), send a receipt."""
    return {
        "start": "reserve",
        "steps": {
            "reserve": _undoable("reserve", "charge"),
            "charge": _undoable("charge", "ship"),
            "ship": ship,
            "receipt": _post("receipt", next="done", idempotent=True, **receipt),
            "done": {"type": "end", "outcome": "ok"},
        },
    }


def _answers(**by_name):
    FakeSender.default = OK
    FakeSender.routes = {f"/api/{name}": deque(items) for name, items in by_name.items()}


def _called():
    return [urlsplit(call.url).path.removeprefix("/api/") for call in FakeSender.calls]


def _undo_calls():
    return [name for name in _called() if name.startswith("undo/")]


def _cancel(run):
    return service.cancel_run(run.scope, run.pk, principal=hooks.OPERATOR)


def _assert_left_for_a_person(run, error):
    run.refresh_from_db()
    assert (run.status, run.error_code) == (RunStatus.FAILED, error)
    assert run.needs_attention is True
    assert _undo_calls() == []
    assert run.steps.filter(kind=StepKind.COMPENSATION).exists() is False


# ---------------------------------------------------------------------------------- a failure


def test_failure_after_the_step_undoes_nothing(connector, run_flow):
    _answers(receipt=[REFUSED])

    run = run_flow(_flow())

    _assert_left_for_a_person(run, "HTTP_422")


@pytest.mark.parametrize("answer", [DOWN, TIMEOUT, json_response(404, {})], ids=str)
def test_uncertain_step_undoes_nothing(connector, run_flow, answer):
    _answers(ship=[TIMEOUT], ask=[answer])

    run = run_flow(_flow())

    _assert_left_for_a_person(run, "REQUEST_TIMEOUT")
    assert _called() == ["reserve", "charge", "ship", "ask"]


def test_step_that_is_confirmed_goes_on(connector, run_flow):
    _answers(ship=[TIMEOUT], receipt=[REFUSED])

    run = run_flow(_flow())

    _assert_left_for_a_person(run, "HTTP_422")
    assert _called() == ["reserve", "charge", "ship", "ask", "receipt"]


@pytest.mark.parametrize(
    ("_case", "answer", "error"),
    [
        ("refused", REFUSED, "HTTP_422"),
        ("never_sent", HttpNetworkError("x", request_sent=False), "NETWORK_ERROR"),
    ],
)
def test_step_that_certainly_failed_is_followed_by_the_undo(
    connector, run_flow, _case, answer, error
):
    _answers(ship=[answer])

    run = run_flow(_flow())

    assert (run.status, run.error_code) == (RunStatus.COMPENSATED, error)
    assert run.needs_attention is False
    assert _undo_calls() == UNDONE


def test_second_final_step_that_fails_does_not_bring_the_undo_back(connector, run_flow):
    definition = _flow()
    definition["steps"]["receipt"] |= {"no_return": True, "confirm": {"path": "/api/ask"}}
    _answers(receipt=[REFUSED])

    run = run_flow(definition)

    _assert_left_for_a_person(run, "HTTP_422")


def test_uncertain_step_that_the_flow_handled_is_still_final(connector, run_flow):
    _answers(ship=[TIMEOUT], ask=[DOWN], receipt=[REFUSED])

    run = run_flow(_flow({**SHIP, "on_error": "receipt"}))

    _assert_left_for_a_person(run, "HTTP_422")


def test_deadline_after_the_step_undoes_nothing(connector, run_flow, settle, time_travel):
    _answers(receipt=[DOWN])
    retry = {"max_attempts": 2, "initial_delay_seconds": RETRY_SECONDS, "jitter": 0}
    definition = _flow(retry=retry)
    run = run_flow(definition)
    assert run.status == RunStatus.WAITING

    time_travel(3600)
    settle()

    _assert_left_for_a_person(run, "RUN_DEADLINE_EXCEEDED")


@pytest.mark.django_db(transaction=True)
def test_deadline_after_the_worker_died_in_the_step_undoes_nothing(
    connector, run_flow, settle, time_travel, die
):
    _answers()
    die(reached=True, path="/api/ship")
    with pytest.raises(WorkerDied):
        run_flow(_flow())

    time_travel(3600)
    settle()

    _assert_left_for_a_person(FlowRun.objects.get(), "RUN_DEADLINE_EXCEEDED")


def test_final_action(make_flow, start, settle):
    definition = {
        "start": "first",
        "steps": {
            "first": {
                "type": "action",
                "action": "test.write",
                "compensate": {"type": "action", "action": "test.unwrite"},
                "next": "final",
            },
            "final": {
                "type": "action",
                "action": "test.write",
                "no_return": True,
                "next": "bad",
            },
            "bad": {"type": "action", "action": "test.leak", "next": "done"},
            "done": {"type": "end", "outcome": "ok"},
        },
    }

    run = start(make_flow(definition))
    settle()

    _assert_left_for_a_person(run, "ACTION_CRASHED")
    assert actions.CALLS == [("write", "first"), ("write", "final")]


def test_final_action_that_fails_is_followed_by_the_undo(make_flow, start, settle):
    definition = {
        "start": "first",
        "steps": {
            "first": {
                "type": "action",
                "action": "test.write",
                "compensate": {"type": "action", "action": "test.unwrite"},
                "next": "final",
            },
            "final": {
                "type": "action",
                "action": "test.leak",
                "no_return": True,
                "next": "done",
            },
            "done": {"type": "end", "outcome": "ok"},
        },
    }

    run = start(make_flow(definition))
    settle()

    run.refresh_from_db()
    assert (run.status, run.needs_attention) == (RunStatus.COMPENSATED, False)
    assert actions.CALLS == [("write", "first"), ("unwrite", "first")]


def test_final_message(connector, run_flow, settings):
    settings.RULE_ENGINE_PUBLISH_TOPICS = ["shipped"]
    final = {"type": "publish", "topic": "shipped", "no_return": True, "next": "receipt"}
    _answers(receipt=[REFUSED])

    run = run_flow(_flow(final))

    _assert_left_for_a_person(run, "HTTP_422")
    assert run.outbox.count() == 1


# ----------------------------------------------------------------------------------- a cancel


def _assert_refused(run):
    with pytest.raises(NotCancellable) as error:
        _cancel(run)
    assert error.value.message == "The run has passed its point of no return."
    run.refresh_from_db()
    assert run.cancel_requested is False
    assert FlowControlEvent.objects.exists() is False


def test_cancel_after_the_step_is_refused(client, connector, run_flow, settle, time_travel):
    _answers(receipt=[DOWN])
    retry = {"max_attempts": 2, "initial_delay_seconds": RETRY_SECONDS, "jitter": 0}
    run = run_flow(_flow(retry=retry))
    assert run.status == RunStatus.WAITING

    response = client.post(
        f"/flows/runs/{run.pk}/cancel/",
        data="{}",
        content_type="application/json",
        headers={"Authorization": "Bearer operator"},
    )

    assert response.status_code == 409
    assert response.json()["error"]["code"] == FlowErrorCode.NOT_CANCELLABLE.value
    _assert_refused(run)
    time_travel(RETRY_SECONDS)
    settle()
    run.refresh_from_db()
    assert (run.status, run.needs_attention) == (RunStatus.SUCCEEDED, False)
    assert _undo_calls() == []


def test_cancel_during_the_call_is_refused(connector, run_flow, on_send):
    """The service may be shipping at this moment."""
    _answers()
    seen = []

    def cancel_meanwhile(send):
        _assert_refused(FlowRun.objects.get())
        seen.append(True)
        return send()

    on_send(cancel_meanwhile, path="/api/ship")
    run = run_flow(_flow())

    assert seen == [True]
    assert run.status == RunStatus.SUCCEEDED


def test_cancel_right_before_the_call_stops_it(connector, run_flow, settle, monkeypatch):
    _answers()
    real = request_step.auth_module.apply_auth

    def cancel_before_ship(profile, context):
        if context.url.endswith("/api/ship"):
            _cancel(FlowRun.objects.get())
        return real(profile, context)

    monkeypatch.setattr(request_step.auth_module, "apply_auth", cancel_before_ship)
    run = run_flow(_flow())

    assert (run.status, run.error_code) == (RunStatus.COMPENSATED, "RUN_CANCELLED")
    assert _called() == ["reserve", "charge", *UNDONE]
    assert run.receipts.filter(step_key="ship").exists() is False


def test_steps_kept_in_memory_are_recorded_when_a_cancel_stops_the_call(
    connector, run_flow, monkeypatch
):
    definition = _flow()
    definition["steps"]["charge"]["next"] = "think"
    definition["steps"]["think"] = {"type": "compute", "set": {"x": "1 + 1"}, "next": "ship"}
    _answers()
    real = request_step.auth_module.apply_auth

    def cancel_before_ship(profile, context):
        if context.url.endswith("/api/ship"):
            _cancel(FlowRun.objects.get())
        return real(profile, context)

    monkeypatch.setattr(request_step.auth_module, "apply_auth", cancel_before_ship)
    run = run_flow(definition)

    assert run.error_code == "RUN_CANCELLED"
    forward = run.steps.filter(kind=StepKind.FORWARD).order_by("pk")
    assert list(forward.values_list("step_key", flat=True)) == ["reserve", "charge", "think"]


@pytest.mark.parametrize("kind", ["action", "publish"])
def test_cancel_before_a_final_step_without_a_call_stops_it(
    connector, run_flow, on_send, settings, kind
):
    settings.RULE_ENGINE_PUBLISH_TOPICS = ["shipped"]
    final = {
        "action": {"type": "action", "action": "test.write"},
        "publish": {"type": "publish", "topic": "shipped"},
    }[kind]
    _answers()

    def cancel_meanwhile(send):
        _cancel(FlowRun.objects.get())
        return send()

    on_send(cancel_meanwhile, path="/api/charge")
    run = run_flow(_flow({**final, "no_return": True, "next": "receipt"}))

    assert (run.status, run.error_code) == (RunStatus.COMPENSATED, "RUN_CANCELLED")
    assert _undo_calls() == UNDONE
    assert actions.CALLS == []
    assert run.outbox.count() == 0


def test_cancel_is_possible_again_after_the_step_was_refused_for_now(
    connector, run_flow, settle, time_travel
):
    _answers(ship=[json_response(429, {})])
    retry = {"max_attempts": 2, "initial_delay_seconds": RETRY_SECONDS, "jitter": 0}
    run = run_flow(_flow({**SHIP, "retry": retry}))
    assert run.receipts.get(step_key="ship").state == ReceiptState.VOID

    _cancel(run)
    settle()

    run.refresh_from_db()
    assert (run.status, run.error_code) == (RunStatus.COMPENSATED, "RUN_CANCELLED")
    assert _undo_calls() == UNDONE


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("dies", [False, True], ids=["answers", "worker_dies"])
def test_run_that_fails_later_still_waits_for_its_branches(
    connector, make_flow, start, settle, time_travel, on_send, dies
):
    """Nothing is undone, but nobody should repair a run while a branch is changing things."""
    definition = _flow({**SHIP, "next": "fork"})
    definition["steps"] |= {
        "fork": {
            "type": "parallel",
            "branches": {"a": {"start": "a"}, "b": {"start": "b"}},
            "join": {"policy": "all"},
            "next": "done",
        },
        "a": _post("a", next="end_a", idempotent=True),
        "b": _post("b", next="end_b", idempotent=True, compensate=_post("undo/b")),
        "end_a": {"type": "branch_end"},
        "end_b": {"type": "branch_end"},
    }
    del definition["steps"]["receipt"]
    _answers(a=[REFUSED])

    def look(send):
        settle()
        run.refresh_from_db()
        assert (run.status, run.needs_attention) == (RunStatus.COMPENSATING, False)
        with pytest.raises(NotCancellable, match="point of no return"):
            _cancel(run)
        response = send()
        if dies:
            raise WorkerDied
        return response

    on_send(look, path="/api/b")
    run = start(make_flow(definition))
    runner.advance_run(run.pk)
    branch = run.branches.get(branch_key="b")
    if dies:
        with pytest.raises(WorkerDied):
            runner.advance_branch(branch.pk)
    else:
        runner.advance_branch(branch.pk)
    time_travel(STALE_SECONDS)
    settle()

    run.refresh_from_db()
    assert (run.status, run.needs_attention) == (RunStatus.FAILED, True)
    assert _undo_calls() == []
    branch.refresh_from_db()
    assert branch.status != BranchStatus.RUNNING
    state = ReceiptState.UNKNOWN if dies else ReceiptState.DONE
    assert run.receipts.get(step_key="b").state == state


@pytest.mark.django_db(transaction=True)
def test_cancel_and_the_step_at_the_same_moment(connector, make_flow, start, settle):
    """Either the cancel was in time and everything is undone, or it was refused and nothing
    is. Never a mix."""
    flow = make_flow(_flow())
    rng = random.Random(14)
    ends = set()
    for turn in range(300):
        if turn >= 50 and len(ends) == 2:
            break
        FakeSender.reset()
        _answers()
        run = start(flow)
        accepted = []

        def work(pk=run.pk):
            try:
                runner.advance_run(pk)
            finally:
                connection.close()

        worker = threading.Thread(target=work)
        worker.start()
        while "charge" not in _called() and worker.is_alive():
            time.sleep(0.0005)
        time.sleep(rng.uniform(0, 0.02))
        try:
            _cancel(run)
            accepted.append(True)
        except NotCancellable:
            accepted.append(False)
        worker.join(timeout=30)
        assert not worker.is_alive()
        settle()

        run.refresh_from_db()
        ends.add((accepted[0], run.status, "ship" in _called(), tuple(_undo_calls())))

    assert ends == {
        (True, RunStatus.COMPENSATED, False, tuple(UNDONE)),
        (False, RunStatus.SUCCEEDED, True, ()),
    }


# ------------------------------------------------------------------------- what is accepted


def _publish(definition):
    flow = service.create_flow("acme", "checked", run_permission="flows.run")
    return publish(flow, with_declared_undo(definition))


def _errors(definition):
    with pytest.raises(PublishError) as caught:
        _publish(definition)
    return caught.value.errors


def _in_a_branch(kind):
    ship = {**SHIP, "next": "end"}
    fork = {
        "parallel": {
            "type": "parallel",
            "branches": {"a": {"start": "ship"}, "b": {"start": "other"}},
        },
        "for_each": {
            "type": "for_each",
            "items": "$.input.items",
            "item_var": "item",
            "max_items": 5,
            "concurrency": 5,
            "body": {"start": "ship"},
        },
    }[kind]
    steps = {
        "fork": {**fork, "next": "done"},
        "ship": ship,
        "end": {"type": "branch_end"},
        "done": {"type": "end", "outcome": "ok"},
    }
    if kind == "parallel":
        steps["other"] = {"type": "compute", "set": {"x": "1"}, "next": "end_b"}
        steps["end_b"] = {"type": "branch_end"}
    return {
        "input": {"fields": [{"name": "items", "type": "list", "default": ["x"]}]},
        "start": "fork",
        "steps": steps,
    }


@pytest.mark.parametrize("kind", ["parallel", "for_each"])
def test_final_step_in_a_branch_is_refused(connector, kind):
    assert _errors(_in_a_branch(kind)) == [
        "steps.ship: no_return is only for a step on the main path, not inside a branch"
    ]


def test_final_request_needs_confirm(connector):
    ship = {key: value for key, value in SHIP.items() if key != "confirm"}

    assert _errors(_flow(ship)) == ["steps.ship: needs confirm, because it is marked no_return"]


def test_final_request_that_changes_nothing_is_refused(connector):
    ship = {key: value for key, value in SHIP.items() if key != "confirm"}

    assert _errors(_flow({**ship, "method": "GET"})) == [
        "steps.ship: no_return is only for a request that can change something"
    ]


@pytest.mark.parametrize("place", ["next", "on_error", "branch"])
def test_later_request_must_be_safe_to_repeat(connector, place):
    definition = _flow()
    steps = definition["steps"]
    steps["bad"] = _post("bad", next="done")
    if place == "next":
        steps["receipt"]["next"] = "bad"
    elif place == "on_error":
        steps["ship"] = {**SHIP, "on_error": "bad"}
    else:
        steps["receipt"]["next"] = "fork"
        steps["bad"]["next"] = "end"
        steps["fork"] = {
            "type": "for_each",
            "items": "$.input.items",
            "item_var": "item",
            "max_items": 5,
            "concurrency": 5,
            "body": {"start": "bad"},
            "next": "done",
        }
        steps["end"] = {"type": "branch_end"}
        definition["input"] = {"fields": [{"name": "items", "type": "list", "default": []}]}

    assert _errors(definition) == [
        "steps.bad: must be safe to repeat (idempotent, PUT or DELETE), "
        "because it comes after ship, which is marked no_return"
    ]


@pytest.mark.parametrize(
    "receipt", [{}, {"idempotent": False, "method": "GET"}, {"idempotent": False, "method": "PUT"}]
)
def test_later_request_that_is_safe_to_repeat_is_accepted(connector, receipt):
    connector.allowed_methods = ["GET", "POST", "PUT"]
    connector.save()
    definition = _flow()
    definition["steps"]["receipt"] |= receipt

    assert _publish(definition).published_at is not None


def test_final_action_is_accepted(connector):
    final = {"type": "action", "action": "test.write", "no_return": True, "next": "receipt"}

    assert _publish(_flow(final)).published_at is not None


@pytest.mark.parametrize(
    ("extra", "message"),
    [
        ({"compensate": _post("undo/ship")}, "a no_return step cannot have compensate"),
        ({"detach": True}, "a detached step cannot use"),
    ],
)
def test_final_step_cannot_also_be_undone_or_detached(extra, message):
    definition = json.loads(json.dumps(_flow({**SHIP, **extra})))

    with pytest.raises(ValidationError, match=message):
        parse_definition(definition)
