"""``confirm`` asks the service whether an uncertain request took effect (AD-33, ADR 0052)."""

import copy
import json
from collections import deque
from urllib.parse import urlsplit

import pytest
from pydantic import ValidationError

from flow_common.errors import PublishError
from flow_core.domain.schema.definition import parse_definition
from flow_core.domain.semantics import versions
from flow_core.execution import service
from flow_core.models import (
    FlowApproval,
    FlowRun,
    FlowVersion,
    ReceiptState,
    RunStatus,
    StepKind,
    StepStatus,
)

from .conftest import WorkerDied
from .fakes import FakeSender, HttpTimeout, json_response
from .flows import with_declared_undo
from .second_person import publish

FOUND = json_response(200, {"id": 81})
ABSENT = json_response(404, {})
DOWN = json_response(503, {})
REFUSED = json_response(422, {})
TIMEOUT = HttpTimeout("x")
STALE_SECONDS = 301
RETRY_SECONDS = 10
ORDER = "A-1"


def _request(name, **extra):
    return {
        "type": "request",
        "connector": "shop",
        "kind": "rest",
        "method": "POST",
        "path": f"/api/{name}",
        **extra,
    }


def _refund(body, max_attempts=3):
    retry = {"max_attempts": max_attempts, "initial_delay_seconds": RETRY_SECONDS, "jitter": 0}
    return _request("refund", body=body, retry=retry)


BY_CHARGE = {"id": "$.vars.charge_id"}
BY_ORDER = {"order": "$.input.order"}
CONFIRM = {"path": "/api/charges/{order}", "path_params": {"order": "$.input.order"}}


def _flow(refund=BY_CHARGE, **charge):
    """Reserve the stock, charge the card, ship."""
    return {
        "input": {"fields": [{"name": "order", "type": "string", "default": ORDER}]},
        "output": {"id": "$.vars.charge_id"},
        "start": "reserve",
        "steps": {
            "reserve": _request("reserve", next="charge", compensate=_request("release")),
            "charge": _request(
                "charge",
                save={"charge_id": "$.response.body.id"},
                confirm=CONFIRM,
                compensate=_refund(refund),
                next="ship",
                **charge,
            ),
            "ship": _request("ship", next="done"),
            "done": {"type": "end", "outcome": "ok"},
        },
    }


def _each(refund=BY_CHARGE):
    flow = _flow(refund)
    charge = {**flow["steps"]["charge"], "next": "end"}
    return {
        "input": {
            "fields": [
                {"name": "order", "type": "string", "default": ORDER},
                {"name": "items", "type": "list", "default": ["x"]},
            ]
        },
        "start": "each",
        "steps": {
            "each": {
                "type": "for_each",
                "items": "$.input.items",
                "item_var": "item",
                "max_items": 5,
                "concurrency": 5,
                "body": {"start": "charge"},
                "next": "done",
            },
            "charge": charge,
            "end": {"type": "branch_end"},
            "done": {"type": "end", "outcome": "ok"},
        },
    }


ASK = f"charges/{ORDER}"


def _answers(confirm=(), **by_name):
    FakeSender.default = FOUND
    FakeSender.routes = {f"/api/{name}": deque(items) for name, items in by_name.items()}
    FakeSender.routes[f"/api/{ASK}"] = deque(confirm)


def _called():
    return [urlsplit(call.url).path.removeprefix("/api/") for call in FakeSender.calls]


def _bodies(name):
    return [
        json.loads(call.body)
        for call in FakeSender.calls
        if urlsplit(call.url).path == f"/api/{name}"
    ]


def _undone(run, kind=StepKind.COMPENSATION):
    rows = run.steps.filter(kind=kind).order_by("pk")
    return list(rows.values_list("step_key", "status"))


# --------------------------------------------------------------------------- when a step fails


@pytest.mark.parametrize(
    ("_case", "answer"),
    [
        ("no_answer", TIMEOUT),
        ("server_error", json_response(500, {})),
        ("answer_without_the_field", json_response(200, {})),
    ],
)
def test_step_succeeds_when_the_result_is_found(connector, run_flow, _case, answer):
    _answers(charge=[answer], confirm=[FOUND])

    run = run_flow(_flow())

    assert (run.status, run.output) == (RunStatus.SUCCEEDED, {"id": 81})
    assert _called() == ["reserve", "charge", ASK, "ship"]
    ask = FakeSender.calls[2]
    assert (ask.method, ask.body) == ("GET", None)
    assert ask.headers["Authorization"] == FakeSender.calls[1].headers["Authorization"]
    charge = run.steps.get(step_key="charge")
    assert (charge.status, charge.http_status) == (StepStatus.SUCCEEDED, 200)
    receipt = run.receipts.get(step_key="charge")
    assert (receipt.state, receipt.saved) == (ReceiptState.DONE, {"charge_id": 81})


def test_found_result_is_used_in_a_branch(connector, run_flow):
    _answers(charge=[TIMEOUT], confirm=[FOUND])

    run = run_flow(_each())

    assert run.status == RunStatus.SUCCEEDED
    assert run.branches.get().vars["charge_id"] == 81


@pytest.mark.parametrize(
    ("_case", "answer"),
    [
        ("absent", ABSENT),
        ("no_answer", TIMEOUT),
        ("server_error", json_response(500, {})),
        ("answer_without_the_field", json_response(200, {})),
    ],
)
def test_step_fails_as_before_when_the_result_is_not_found(connector, run_flow, _case, answer):
    _answers(charge=[TIMEOUT], confirm=[answer])
    definition = _flow(BY_ORDER)
    definition["output"] = {}
    definition["steps"]["charge"]["on_error"] = "done"

    run = run_flow(definition)

    assert run.status == RunStatus.SUCCEEDED
    assert _called() == ["reserve", "charge", ASK]
    charge = run.steps.get(step_key="charge")
    assert (charge.status, charge.error_code) == (StepStatus.FAILED, "REQUEST_TIMEOUT")
    assert run.receipts.get(step_key="charge").state == ReceiptState.UNKNOWN


PENDING = json_response(200, {"id": 81, "status": "pending"})
READY = json_response(200, {"id": 81, "status": "ready"})
UNTIL_READY = {
    "max_attempts": 1,
    "retry_when": {"ref": "$.response.body.status", "op": "eq", "value": "pending"},
}


def test_result_that_is_still_pending_is_not_a_success(connector, run_flow):
    _answers(charge=[PENDING], confirm=[PENDING, READY])

    run = run_flow(_flow(idempotent=True, retry=UNTIL_READY))

    assert (run.status, run.error_code) == (RunStatus.COMPENSATED, "RETRY_EXHAUSTED")
    assert "ship" not in _called()
    assert _bodies("refund") == [{"id": 81}]


def test_result_that_is_ready_by_now_is_a_success(connector, run_flow):
    _answers(charge=[PENDING], confirm=[READY])

    run = run_flow(_flow(idempotent=True, retry=UNTIL_READY))

    assert (run.status, run.output) == (RunStatus.SUCCEEDED, {"id": 81})


def test_question_leaves_a_line_in_the_log(connector, run_flow, caplog):
    _answers(charge=[TIMEOUT], confirm=[ABSENT])

    with caplog.at_level("INFO", logger="flow_core.execution.attempts"):
        run = run_flow(_flow())

    asked = [line for line in caplog.messages if "confirm" in line]
    assert asked == [
        f"Run {run.pk}, step charge failed with REQUEST_TIMEOUT; "
        "confirm did not find a result (HTTP_404)"
    ]


def test_nothing_is_asked_when_the_request_certainly_failed(connector, run_flow):
    _answers(charge=[REFUSED])

    run = run_flow(_flow())

    assert (run.status, run.error_code) == (RunStatus.COMPENSATED, "HTTP_422")
    assert _called() == ["reserve", "charge", "release"]


def test_earlier_uncertain_attempt_is_asked_about(connector, run_flow, settle, time_travel):
    _answers(charge=[TIMEOUT, REFUSED], confirm=[FOUND])
    retry = {"max_attempts": 2, "initial_delay_seconds": RETRY_SECONDS, "jitter": 0}
    run = run_flow(_flow(idempotent=True, retry=retry))
    assert _called() == ["reserve", "charge"]

    time_travel(RETRY_SECONDS)
    settle()

    run.refresh_from_db()
    assert (run.status, run.output) == (RunStatus.SUCCEEDED, {"id": 81})
    assert _called() == ["reserve", "charge", "charge", ASK, "ship"]


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("definition", [_flow(), _each()], ids=["run", "branch"])
def test_request_of_a_dead_worker_is_asked_about(
    connector, run_flow, settle, time_travel, die, definition
):
    _answers(confirm=[FOUND])
    die(reached=True, path="/api/charge")
    with pytest.raises(WorkerDied):
        run_flow(definition)

    time_travel(STALE_SECONDS)
    settle()

    assert FlowRun.objects.get().status == RunStatus.SUCCEEDED
    assert _called().count("charge") == 1
    assert _called().count(ASK) == 1


@pytest.mark.django_db(transaction=True)
def test_lost_request_that_is_not_found_keeps_its_error(
    connector, run_flow, settle, time_travel, die
):
    _answers(confirm=[ABSENT, ABSENT])
    die(reached=True, path="/api/charge")
    with pytest.raises(WorkerDied):
        run_flow(_flow())

    time_travel(STALE_SECONDS)
    settle()

    run = FlowRun.objects.get()
    assert (run.status, run.error_code) == (RunStatus.COMPENSATED, "REQUEST_OUTCOME_UNKNOWN")


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize(
    ("_case", "asked", "status", "undone"),
    [
        ("step", [WorkerDied(), FOUND], RunStatus.SUCCEEDED, []),
        ("undo", [ABSENT, WorkerDied(), FOUND], RunStatus.COMPENSATED, [{"id": 81}]),
    ],
)
def test_worker_that_dies_while_it_asks_only_repeats_the_question(
    connector, run_flow, settle, time_travel, _case, asked, status, undone
):
    _answers(charge=[TIMEOUT], confirm=asked)
    with pytest.raises(WorkerDied):
        run_flow(_flow())

    time_travel(STALE_SECONDS)
    settle()

    assert FlowRun.objects.get().status == status
    assert _called().count("charge") == 1
    assert _called().count(ASK) == len(asked)
    assert _bodies("refund") == undone


# ------------------------------------------------------------------------- before a step is undone


@pytest.mark.parametrize("definition", [_flow(), _each()], ids=["run", "branch"])
def test_undo_uses_the_value_that_was_found(connector, run_flow, definition):
    _answers(charge=[TIMEOUT], confirm=[TIMEOUT, FOUND])

    run = run_flow(definition)

    assert run.status == RunStatus.COMPENSATED
    assert _bodies("refund") == [{"id": 81}]
    assert _called().count(ASK) == 2


def test_found_value_is_kept_while_the_undo_is_retried(connector, run_flow, settle, time_travel):
    _answers(charge=[TIMEOUT], confirm=[TIMEOUT, FOUND, ABSENT], refund=[DOWN, FOUND])
    run = run_flow(_flow())

    time_travel(RETRY_SECONDS)
    settle()

    run.refresh_from_db()
    assert run.status == RunStatus.COMPENSATED
    assert _bodies("refund") == [{"id": 81}, {"id": 81}]
    assert _called().count(ASK) == 2


def test_each_branch_keeps_its_own_result(connector, run_flow):
    definition = _each()
    definition["input"]["fields"][1]["default"] = ["x", "y", "z"]
    charge = definition["steps"]["charge"]
    charge["confirm"] = {"path": "/api/charges/{item}", "path_params": {"item": "$.vars.item"}}
    definition["steps"]["each"] |= {"join": {"policy": "all_settled"}, "next": "bad"}
    definition["steps"]["bad"] = _request("bad", next="done")
    _answers(charge=[TIMEOUT] * 3, bad=[REFUSED])
    FakeSender.routes |= {
        "/api/charges/x": deque([TIMEOUT, json_response(200, {"id": 1})]),
        "/api/charges/y": deque([TIMEOUT, json_response(200, {"id": 2})]),
        "/api/charges/z": deque([TIMEOUT, ABSENT]),
    }

    run = run_flow(definition)

    assert run.status == RunStatus.COMPENSATED
    assert sorted(body["id"] for body in _bodies("refund")) == [1, 2]
    receipts = (
        run.receipts.filter(step_key="charge").order_by("branch_key").values_list("state", "saved")
    )
    assert list(receipts) == [
        (ReceiptState.DONE, {"charge_id": 1}),
        (ReceiptState.DONE, {"charge_id": 2}),
        (ReceiptState.UNKNOWN, {}),
    ]


def test_each_undo_has_all_its_attempts(connector, run_flow, settle, time_travel):
    definition = _flow(BY_ORDER)
    release = _refund({})
    definition["steps"]["reserve"]["compensate"] = {**release, "path": "/api/release"}
    _answers(ship=[REFUSED], refund=[DOWN, DOWN, FOUND], release=[DOWN, DOWN, FOUND])
    run = run_flow(definition)

    for delay in (RETRY_SECONDS, 2 * RETRY_SECONDS) * 2:
        time_travel(delay)
        settle()

    run.refresh_from_db()
    assert run.status == RunStatus.COMPENSATED
    assert (_called().count("refund"), _called().count("release")) == (3, 3)


@pytest.mark.parametrize("status", [404, 410])
def test_undo_is_skipped_when_there_is_nothing_to_undo(connector, run_flow, status):
    _answers(charge=[TIMEOUT], confirm=[TIMEOUT, json_response(status, {})])

    run = run_flow(_flow())

    assert (run.status, run.error_code) == (RunStatus.COMPENSATED, "REQUEST_TIMEOUT")
    assert _called() == ["reserve", "charge", ASK, ASK, "release"]
    assert _undone(run) == [("charge", StepStatus.SKIPPED), ("reserve", StepStatus.SUCCEEDED)]
    assert run.steps.get(status=StepStatus.SKIPPED).http_status == status


def test_value_of_the_same_name_from_an_earlier_step_is_not_used(connector, run_flow):
    definition = _flow()
    definition["steps"]["reserve"]["save"] = {"charge_id": "$.response.body.id"}
    _answers(reserve=[json_response(200, {"id": 5})], charge=[TIMEOUT], confirm=[TIMEOUT, ABSENT])

    run = run_flow(definition)

    assert run.status == RunStatus.COMPENSATED
    assert _bodies("refund") == []


@pytest.mark.parametrize(
    ("_case", "answer"), [("absent", ABSENT), ("unavailable", DOWN), ("no_answer", TIMEOUT)]
)
def test_undo_that_needs_no_saved_value_is_sent_anyway(connector, run_flow, _case, answer):
    _answers(charge=[TIMEOUT], confirm=[ABSENT, answer])

    run = run_flow(_flow(BY_ORDER))

    assert run.status == RunStatus.COMPENSATED
    assert _called() == ["reserve", "charge", ASK, ASK, "refund", "release"]
    assert _bodies("refund") == [{"order": ORDER}]


def test_question_is_repeated_while_the_service_is_unavailable(
    connector, run_flow, settle, time_travel
):
    _answers(charge=[TIMEOUT], confirm=[TIMEOUT, DOWN, TIMEOUT, FOUND])
    run = run_flow(_flow())
    assert run.status == RunStatus.COMPENSATING
    assert _bodies("refund") == []

    for delay in (RETRY_SECONDS, 2 * RETRY_SECONDS):
        time_travel(delay)
        settle()

    run.refresh_from_db()
    assert run.status == RunStatus.COMPENSATED
    assert _bodies("refund") == [{"id": 81}]
    assert _undone(run, StepKind.CONFIRM) == [
        ("charge", StepStatus.RETRYING),
        ("charge", StepStatus.RETRYING),
        ("charge", StepStatus.SUCCEEDED),
    ]
    assert _undone(run) == [("charge", StepStatus.SUCCEEDED), ("reserve", StepStatus.SUCCEEDED)]


def test_undo_has_all_its_attempts_after_the_question(connector, run_flow, settle, time_travel):
    _answers(charge=[TIMEOUT], confirm=[TIMEOUT, DOWN, DOWN, FOUND], refund=[DOWN, DOWN, FOUND])
    run = run_flow(_flow())

    for delay in (RETRY_SECONDS, 2 * RETRY_SECONDS) * 2:
        time_travel(delay)
        settle()

    run.refresh_from_db()
    assert run.status == RunStatus.COMPENSATED
    assert _bodies("refund") == [{"id": 81}] * 3


def test_result_that_is_found_between_two_undos_changes_nothing(
    connector, run_flow, settle, time_travel
):
    """The undo does not need it, so it has been sent before the question was answered."""
    _answers(charge=[TIMEOUT], confirm=[TIMEOUT, DOWN, FOUND], refund=[DOWN, DOWN, FOUND])
    run = run_flow(_flow(BY_ORDER))

    for delay in (RETRY_SECONDS, 2 * RETRY_SECONDS):
        time_travel(delay)
        settle()

    run.refresh_from_db()
    assert run.status == RunStatus.COMPENSATED
    assert _bodies("refund") == [{"order": ORDER}] * 3
    assert _called().count(ASK) == 3


@pytest.mark.parametrize(
    ("_case", "answer", "error"),
    [
        ("refused", json_response(403, {}), "HTTP_403"),
        ("answer_without_the_field", json_response(200, {}), "SAVE_PATH_MISSING"),
    ],
)
def test_undo_fails_when_the_question_is_not_answered(connector, run_flow, _case, answer, error):
    definition = _flow()
    definition["steps"]["charge"]["compensate"]["retry"] = {"max_attempts": 1}
    _answers(charge=[TIMEOUT], confirm=[TIMEOUT, answer])

    run = run_flow(definition)

    assert run.status == RunStatus.COMPENSATION_FAILED
    assert _called() == ["reserve", "charge", ASK, ASK]
    failed = run.steps.get(kind=StepKind.CONFIRM)
    assert (failed.status, failed.error_code) == (StepStatus.FAILED, error)
    assert _undone(run) == []


def test_nothing_is_asked_before_a_step_that_succeeded_is_undone(connector, run_flow):
    _answers(ship=[REFUSED])

    run = run_flow(_flow())

    assert run.status == RunStatus.COMPENSATED
    assert _called() == ["reserve", "charge", "ship", "refund", "release"]
    assert _bodies("refund") == [{"id": 81}]


# ------------------------------------------------------------------------------- what is accepted


def _publish(definition):
    flow = service.create_flow("acme", "checked", run_permission="flows.run")
    return publish(flow, with_declared_undo(definition))


def _errors(definition):
    with pytest.raises(PublishError) as caught:
        _publish(definition)
    return caught.value.errors


@pytest.mark.parametrize("value", ["$.vars.charge_id", "$.vars"])
def test_confirm_is_required_when_the_undo_uses_what_the_step_saves(connector, value):
    definition = _flow({"id": value})
    del definition["steps"]["charge"]["confirm"]

    assert _errors(definition) == [
        "steps.charge: needs confirm, because compensate uses a value that the step itself saves"
    ]


@pytest.mark.parametrize("value", ["$", "$.vars..id", "$.a b"])
def test_malformed_reference_in_the_undo_is_reported(connector, value):
    definition = _flow({"id": value})
    del definition["steps"]["charge"]["confirm"]

    errors = _errors(definition)

    assert len(errors) == 1
    assert errors[0].startswith("steps.charge.compensate: ")
    assert repr(value) in errors[0]


def test_confirm_is_not_required_when_the_value_comes_from_elsewhere(connector):
    definition = _flow({"order": "$.input.order", "stock": "$.vars.stock_id"})
    definition["steps"]["reserve"]["save"] = {"stock_id": "$.response.body.id"}
    del definition["steps"]["charge"]["confirm"]

    assert _publish(definition).published_at is not None


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (
            {"path": "/private/charges"},
            "steps.charge.confirm: path is outside the allowed prefixes of shop",
        ),
        (
            {"path_params": {"order": "$.input.nothing"}},
            "steps.charge.confirm: unknown input field in $.input.nothing",
        ),
        (
            {"path_params": {"order": "$.vars.charge_id"}},
            "steps.charge.confirm: cannot use a value that the step itself saves",
        ),
    ],
)
def test_confirm_is_checked_like_a_request(connector, change, message):
    definition = _flow()
    definition["steps"]["charge"]["confirm"] = {**CONFIRM, **change}

    assert _errors(definition) == [message]


def test_confirm_needs_a_connector_that_allows_get(connector):
    connector.allowed_methods = ["POST"]
    connector.save()

    assert _errors(_flow()) == ["steps.charge.confirm: method GET is not allowed on shop"]


def test_confirm_is_always_a_get(connector):
    definition = _flow()
    definition["steps"]["charge"]["confirm"] = {**CONFIRM, "method": "POST"}

    with pytest.raises(ValidationError, match=r"charge\.request\.confirm\.method"):
        parse_definition(definition)


def test_confirm_needs_a_path(connector):
    definition = _flow()
    definition["steps"]["charge"]["confirm"] = {"path": ""}

    errors = _errors(definition)

    assert len(errors) == 1
    assert errors[0].startswith("steps.charge.request.confirm.path: ")
    assert "at least 1 character" in errors[0]


def test_condition_shared_with_the_question_is_reported_once(connector):
    definition = _flow()
    definition["steps"]["charge"]["retry"] = {
        "retry_when": {"ref": "$.input.nothing", "op": "exists"}
    }

    assert _errors(definition) == [
        "steps.charge.retry.retry_when: unknown input field in $.input.nothing"
    ]


def test_confirm_on_a_request_that_changes_nothing_is_refused(connector):
    definition = _flow()
    definition["steps"]["charge"]["method"] = "GET"

    assert _errors(definition) == [
        "steps.charge.confirm: is only for a request that can change something"
    ]


# ------------------------------------------------------------------ versions published before this


def test_version_from_before_can_be_published_again_as_it_was(connector, monkeypatch):
    """Its definition does not know the new fields, and the new rule does not apply to it."""
    definition = _flow()
    del definition["steps"]["charge"]["confirm"]
    monkeypatch.setattr(versions, "LATEST", 1)
    old = _publish(definition)
    stored = copy.deepcopy(old.definition)
    for step in stored["steps"].values():
        step.pop("confirm", None)
    FlowVersion.objects.filter(pk=old.pk).update(definition=stored, definition_hash="before")
    FlowApproval.objects.filter(version=old).update(definition_hash="before")
    monkeypatch.undo()
    old.flow.refresh_from_db()
    publish(old.flow, with_declared_undo(_flow()))
    old = FlowVersion.objects.get(pk=old.pk)

    service.publish_version(old)

    old.refresh_from_db()
    assert old.flow.active_version_id == old.pk
    assert (old.definition, old.definition_hash) == (stored, "before")
