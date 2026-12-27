"""A request that can change something is written down before it is sent (AD-35, ADR 0054)."""

from io import StringIO

import pytest
from django.core.management import call_command
from django.db import connection

from flow_common.errors import ErrorCategory
from flow_core.domain.semantics.effects import changes_something
from flow_core.models import FlowRun, ReceiptState, RunStatus, StepReceipt, StepStatus
from flow_integrations.http import request_step
from flow_integrations.http.sender import HttpError
from flow_legacy import runner

from .conftest import WorkerDied
from .fakes import FakeSender, HttpNetworkError, HttpTimeout, json_response

CHARGED = json_response(200, {"id": 81})
LOST = "REQUEST_OUTCOME_UNKNOWN"
STALE_SECONDS = 301


def _charge(**extra):
    return {
        "output": {"id": "$.vars.charge_id"},
        "start": "charge",
        "steps": {
            "charge": {
                "type": "request",
                "connector": "shop",
                "kind": "rest",
                "method": "POST",
                "path": "/api/charge",
                "save": {"charge_id": "$.response.body.id"},
                "retry": {"max_attempts": 2, "initial_delay_seconds": 10, "jitter": 0},
                "next": "done",
                **extra,
            },
            "done": {"type": "end", "outcome": "ok"},
        },
    }


BRANCH = {
    "input": {
        "fields": [{"name": "items", "type": "list", "item_type": "integer", "default": [1]}]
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
        "charge": {**_charge()["steps"]["charge"], "next": "end"},
        "end": {"type": "branch_end"},
        "done": {"type": "end", "outcome": "ok"},
    },
}


def _receipts(run=None):
    rows = StepReceipt.objects.order_by("pk")
    if run is not None:
        rows = rows.filter(run=run)
    return list(rows.values_list("step_key", "attempt", "state", "saved"))


@pytest.fixture
def connector(connector):
    connector.allowed_methods = ["GET", "POST", "PUT", "PATCH", "DELETE"]
    connector.save()
    return connector


# --------------------------------------------------------------------------- what is recorded


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize(("_case", "definition"), [("run", _charge()), ("branch", BRANCH)])
def test_sent_is_committed_before_the_call_and_done_after(
    connector, run_flow, on_send, _case, definition
):
    seen = []

    def look(send):
        other = connection.copy()
        try:
            with other.cursor() as cursor:
                cursor.execute("SELECT step_key, state FROM rule_engine_stepreceipt")
                seen.extend(cursor.fetchall())
        finally:
            other.close()
        return send()

    on_send(look)
    FakeSender.push(CHARGED)
    run = run_flow(definition)

    assert run.status == RunStatus.SUCCEEDED
    assert seen == [("charge", ReceiptState.SENT)]
    assert _receipts(run) == [("charge", 1, ReceiptState.DONE, {"charge_id": 81})]


@pytest.mark.parametrize(
    ("method", "expected"),
    [
        ("GET", False),
        ("HEAD", False),
        ("OPTIONS", False),
        ("POST", True),
        ("PUT", True),
        ("PATCH", True),
        ("DELETE", True),
    ],
)
def test_only_reading_methods_change_nothing(method, expected):
    assert changes_something(method) is expected


@pytest.mark.parametrize(
    ("method", "count"), [("GET", 0), ("POST", 1), ("PUT", 1), ("PATCH", 1), ("DELETE", 1)]
)
def test_receipt_for_each_method(connector, run_flow, method, count):
    FakeSender.push(CHARGED)

    run = run_flow(_charge(method=method))

    assert run.status == RunStatus.SUCCEEDED
    assert StepReceipt.objects.filter(run=run).count() == count


@pytest.mark.parametrize("document", ["query { a }", "mutation { a }"])
def test_receipt_for_every_graphql_request(connector, run_flow, document):
    FakeSender.push(json_response(200, {"data": {"a": 1}, "id": 81}))
    definition = _charge(kind="graphql", document=document, path="/api/graphql/")
    del definition["steps"]["charge"]["method"]

    run = run_flow(definition)

    assert _receipts(run) == [("charge", 1, ReceiptState.DONE, {"charge_id": 81})]


def test_no_receipt_in_version_1(
    connector,
    run_flow,
):
    FakeSender.push(CHARGED)

    run = run_flow(_charge(), semantics_version=1)

    assert (run.status, run.output) == (RunStatus.SUCCEEDED, {"id": 81})
    assert StepReceipt.objects.exists() is False


@pytest.mark.parametrize(
    ("_case", "answer", "state"),
    [
        ("refused", json_response(422, {}), ReceiptState.VOID),
        ("never_sent", HttpNetworkError("x", request_sent=False), ReceiptState.VOID),
        ("connection_lost", HttpNetworkError("x", request_sent=True), ReceiptState.UNKNOWN),
        ("no_answer", HttpTimeout("x"), ReceiptState.UNKNOWN),
        ("other_error_of_the_sender", HttpError("x"), ReceiptState.UNKNOWN),
        ("server_error", json_response(500, {}), ReceiptState.UNKNOWN),
        ("request_timeout", json_response(408, {}), ReceiptState.UNKNOWN),
        ("answer_without_the_field", json_response(200, {}), ReceiptState.UNKNOWN),
    ],
)
def test_failed_attempt_is_void_or_unknown(connector, run_flow, _case, answer, state):
    FakeSender.push(answer)

    run = run_flow(_charge(retry={"max_attempts": 1}))

    assert run.status == RunStatus.FAILED
    assert _receipts(run) == [("charge", 1, state, {})]


def test_request_that_is_stopped_before_sending_has_no_receipt(connector, make_flow, start, settle):
    flow = make_flow(_charge())
    connector.enabled = False
    connector.save()

    run = start(flow)
    settle()

    run.refresh_from_db()
    assert (run.status, run.error_code) == (RunStatus.FAILED, "CONNECTOR_UNAVAILABLE")
    assert StepReceipt.objects.exists() is False
    assert FakeSender.calls == []


def test_each_attempt_has_a_receipt(connector, run_flow, settle, time_travel):
    FakeSender.push(json_response(429, {}))
    FakeSender.push(CHARGED)
    run = run_flow(_charge())

    time_travel(11)
    settle()

    run.refresh_from_db()
    assert run.status == RunStatus.SUCCEEDED
    assert _receipts(run) == [
        ("charge", 1, ReceiptState.VOID, {}),
        ("charge", 2, ReceiptState.DONE, {"charge_id": 81}),
    ]


# ------------------------------------------------------------------------- a worker that dies


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("definition", [_charge(), BRANCH], ids=["run", "branch"])
@pytest.mark.parametrize("reached", [False, True])
def test_unsafe_request_is_not_sent_again(
    connector, run_flow, settle, time_travel, die, definition, reached
):
    die(reached=reached)
    with pytest.raises(WorkerDied):
        run_flow(definition)

    time_travel(STALE_SECONDS)
    settle()

    run = FlowRun.objects.get()
    assert run.status == RunStatus.FAILED
    assert len(FakeSender.calls) == int(reached)
    assert _receipts(run) == [("charge", 1, ReceiptState.UNKNOWN, {})]
    failed = run.steps.get(step_key="charge")
    assert (failed.status, failed.error_code) == (StepStatus.FAILED, LOST)


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("reached", [False, True])
@pytest.mark.parametrize(
    "extra", [{"idempotent": True}, {"method": "PUT"}, {"method": "DELETE"}], ids=str
)
def test_repeatable_request_is_sent_again_with_the_same_key(
    connector, run_flow, settle, time_travel, die, extra, reached
):
    FakeSender.default = CHARGED
    die(reached=reached)
    with pytest.raises(WorkerDied):
        run_flow(_charge(**extra))

    time_travel(STALE_SECONDS)
    settle()

    run = FlowRun.objects.get()
    assert (run.status, run.output) == (RunStatus.SUCCEEDED, {"id": 81})
    assert _receipts(run) == [("charge", 1, ReceiptState.DONE, {"charge_id": 81})]
    assert len(FakeSender.calls) == 1 + reached
    keys = {call.headers[connector.idempotency_header] for call in FakeSender.calls}
    assert keys == {f"{run.pk}::charge"}


@pytest.mark.django_db(transaction=True)
def test_refusal_does_not_settle_an_earlier_lost_attempt(
    connector, run_flow, settle, time_travel, die
):
    die(reached=True)
    with pytest.raises(WorkerDied):
        run_flow(_charge(idempotent=True))
    FakeSender.push(json_response(422, {}))

    time_travel(STALE_SECONDS)
    settle()

    run = FlowRun.objects.get()
    assert (run.status, run.error_code) == (RunStatus.FAILED, "HTTP_422")
    assert _receipts(run) == [("charge", 1, ReceiptState.UNKNOWN, {})]


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("stopped_by", ["CONNECTOR_UNAVAILABLE", "AUTH_TOKEN_REJECTED"])
def test_attempt_that_never_left_does_not_settle_an_earlier_lost_one(
    connector, run_flow, settle, time_travel, die, monkeypatch, stopped_by
):
    die(reached=True)
    with pytest.raises(WorkerDied):
        run_flow(_charge(idempotent=True))

    if stopped_by == "CONNECTOR_UNAVAILABLE":
        connector.enabled = False
        connector.save()
    else:

        def refuse(*args):
            raise request_step.auth_module.AuthFailure(stopped_by, ErrorCategory.INTERNAL)

        monkeypatch.setattr(request_step.auth_module, "apply_auth", refuse)
    time_travel(STALE_SECONDS)
    settle()

    run = FlowRun.objects.get()
    assert (run.status, run.error_code) == (RunStatus.FAILED, stopped_by)
    assert len(FakeSender.calls) == 1
    assert _receipts(run) == [("charge", 1, ReceiptState.UNKNOWN, {})]


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize(
    ("answer", "status", "receipt"),
    [
        (CHARGED, RunStatus.SUCCEEDED, (ReceiptState.DONE, {"charge_id": 81})),
        (json_response(422, {}), RunStatus.FAILED, (ReceiptState.VOID, {})),
        (HttpTimeout("x"), RunStatus.FAILED, (ReceiptState.UNKNOWN, {})),
    ],
    ids=["succeeds", "is_refused_again", "gets_no_answer"],
)
def test_refused_request_may_be_sent_again_when_the_step_was_not_recorded(
    connector, run_flow, settle, time_travel, monkeypatch, answer, status, receipt
):
    """The refusal is certain, so even an unsafe request can be repeated."""
    FakeSender.push(json_response(422, {}))
    FakeSender.push(answer)
    with monkeypatch.context() as patch, pytest.raises(WorkerDied):

        def dies(*args, **kwargs):
            raise WorkerDied

        patch.setattr(runner, "_step_failed", dies)
        run_flow(_charge())
    assert _receipts() == [("charge", 1, ReceiptState.VOID, {})]

    time_travel(STALE_SECONDS)
    settle()

    run = FlowRun.objects.get()
    assert run.status == status
    assert _receipts(run) == [("charge", 1, *receipt)]


@pytest.mark.django_db(transaction=True)
def test_saved_answer_is_used_when_the_step_was_not_recorded(
    connector, run_flow, settle, time_travel, monkeypatch
):
    FakeSender.push(CHARGED)
    with monkeypatch.context() as patch, pytest.raises(WorkerDied):

        def dies(*args, **kwargs):
            raise WorkerDied

        patch.setattr(runner, "_succeed_step", dies)
        run_flow(_charge())
    assert _receipts() == [("charge", 1, ReceiptState.DONE, {"charge_id": 81})]

    time_travel(STALE_SECONDS)
    settle()

    run = FlowRun.objects.get()
    assert (run.status, run.output) == (RunStatus.SUCCEEDED, {"id": 81})
    assert len(FakeSender.calls) == 1


# ------------------------------------------------------------- a worker that lost its claim


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("definition", [_charge(), BRANCH], ids=["run", "branch"])
def test_worker_that_lost_its_claim_does_not_send(
    connector, run_flow, settle, time_travel, monkeypatch, definition
):
    """Another worker takes over at the last moment before the first one would send."""
    FakeSender.push(CHARGED)
    real = request_step.auth_module.apply_auth
    recorded = []

    def apply_auth(*args):
        monkeypatch.setattr(request_step.auth_module, "apply_auth", real)
        time_travel(STALE_SECONDS)
        settle()
        recorded.extend([_receipts(), len(FakeSender.calls)])
        return real(*args)

    monkeypatch.setattr(request_step.auth_module, "apply_auth", apply_auth)
    run_flow(definition)

    assert recorded == [[("charge", 1, ReceiptState.DONE, {"charge_id": 81})], 1]
    assert [_receipts(), len(FakeSender.calls)] == recorded
    assert FlowRun.objects.get().status == RunStatus.SUCCEEDED


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("definition", [_charge(), BRANCH], ids=["run", "branch"])
@pytest.mark.parametrize("answer", [CHARGED, json_response(422, {})], ids=["200", "422"])
def test_late_answer_changes_nothing(
    connector, run_flow, settle, time_travel, on_send, definition, answer
):
    """The other worker has given the request up by the time the first one gets its answer."""
    FakeSender.push(answer)

    def answer_late(send):
        response = send()
        time_travel(STALE_SECONDS)
        settle()
        return response

    on_send(answer_late)
    run_flow(definition)

    run = FlowRun.objects.get()
    assert run.status == RunStatus.FAILED
    assert _receipts(run) == [("charge", 1, ReceiptState.UNKNOWN, {})]
    assert len(FakeSender.calls) == 1
    assert run.steps.get(step_key="charge").error_code == LOST


# ----------------------------------------------------------------------------- the migration


def test_foreign_key_does_not_wait_long_for_the_runs(db):
    out = StringIO()
    call_command("sqlmigrate", "rule_engine", "0008_step_receipt", stdout=out)
    statements = out.getvalue().splitlines()

    limits = [line for line in statements if "lock_timeout" in line]
    assert limits == ["SET LOCAL lock_timeout = '5s';"]
    key = next(line for line in statements if "REFERENCES" in line)
    assert statements.index(limits[0]) < statements.index(key)
