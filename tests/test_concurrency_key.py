"""At most one run at a time for one record, if the flow asks for it (AD-34, ADR 0053)."""

import json
import threading
from io import StringIO

import pytest
from django.core.management import call_command
from django.db import IntegrityError, connection, transaction
from django.test.utils import CaptureQueriesContext

from flow_common.errors import FlowErrorCode, KeyBusy, PublishError
from flow_core.execution import concurrency, service
from flow_core.models import FlowRun, KeyState, RunStatus
from flow_legacy import runner

from .fakes import FakeSender, json_response
from .flows import keyed_flow
from .hooks import OPERATOR
from .migrations_helper import table_files, tables_as_of
from .second_person import publish
from .test_postgres_concurrency import _in_threads

ORDER = {"order_id": "7"}
BUSY = "Another run is working on this record."
BEFORE = "0012_change_history"
OK, REFUSED = json_response(200, {}), json_response(422, {})


@pytest.fixture
def refusing(make_flow):
    return make_flow(keyed_flow("refuse"))


def _post(client, flow, body):
    return client.post(
        f"/flows/flows/{flow.slug}/runs/",
        data=json.dumps(body),
        content_type="application/json",
        headers={"Authorization": "Bearer viewer"},
    )


def _requests():
    """One request that is undone, then one that is not."""
    post = {"type": "request", "connector": "shop", "kind": "rest", "method": "POST"}
    undo = {**post, "path": "/api/undo", "retry": {"max_attempts": 1}}
    return keyed_flow(
        "refuse",
        start="first",
        steps={
            "first": {**post, "path": "/api/first", "compensate": undo, "next": "second"},
            "second": {**post, "path": "/api/second", "next": "done"},
            "done": {"type": "end", "outcome": "ok"},
        },
    )


# ------------------------------------------------------------------------- a busy key


def test_second_start_for_a_busy_key_is_refused(client, refusing, start):
    holder = start(refusing, ORDER)

    response = _post(client, refusing, {"input": ORDER})

    assert response.status_code == 409
    assert response.json() == {"error": {"code": FlowErrorCode.KEY_BUSY.value, "message": BUSY}}
    assert FlowRun.objects.get().pk == holder.pk
    assert holder.key_state == KeyState.HOLDING


def test_other_scope_other_flow_and_other_record_are_not_busy(refusing, make_flow, start):
    other_flow = make_flow(keyed_flow("refuse"))
    elsewhere = service.create_flow("other", refusing.slug, run_permission="flows.run")
    publish(elsewhere, keyed_flow("refuse"))
    start(refusing, ORDER)

    runs = [
        start(refusing, {"order_id": "8"}),
        start(other_flow, ORDER),
        service.start_run("other", elsewhere.slug, ORDER, principal=OPERATOR),
    ]

    assert [run.key_state for run in runs] == [KeyState.HOLDING] * 3
    assert FlowRun.objects.count() == 4


@pytest.mark.parametrize(
    ("answers", "status"),
    [
        ([OK, OK], RunStatus.SUCCEEDED),
        ([REFUSED], RunStatus.FAILED),
        ([OK, REFUSED, OK], RunStatus.COMPENSATED),
    ],
)
def test_key_is_free_after_the_holder_ends(connector, make_flow, start, settle, answers, status):
    flow = make_flow(_requests())
    FakeSender.queue.extend(answers)
    holder = start(flow, ORDER)
    settle()

    second = start(flow, ORDER)

    holder.refresh_from_db()
    assert (holder.status, holder.key_state) == (status, KeyState.NONE)
    assert second.key_state == KeyState.HOLDING


def test_key_is_free_after_the_holder_is_cancelled(refusing, start, settle, scope):
    holder = start(refusing, ORDER)
    service.cancel_run(scope, holder.pk, principal=OPERATOR)
    with pytest.raises(KeyBusy):
        start(refusing, ORDER)
    settle()

    second = start(refusing, ORDER)

    holder.refresh_from_db()
    assert (holder.status, holder.key_state) == (RunStatus.FAILED, KeyState.NONE)
    assert second.key_state == KeyState.HOLDING


def test_key_is_kept_while_the_run_is_undone(connector, make_flow, start, settle):
    """The record is half repaired until the undo is done."""
    flow = make_flow(_requests())
    FakeSender.queue.extend([OK, REFUSED, json_response(503, {})])
    undoing = start(flow, ORDER)
    settle()
    undoing.refresh_from_db()
    assert undoing.status == RunStatus.COMPENSATING

    with pytest.raises(KeyBusy):
        start(flow, ORDER)

    assert FlowRun.objects.get().pk == undoing.pk


def test_key_stays_taken_if_the_end_is_rolled_back(refusing, start):
    start(refusing, ORDER)
    run = runner._claim_run(FlowRun.objects.get().pk)

    with pytest.raises(ZeroDivisionError), transaction.atomic():
        runner.finalize.end_run(run, run.claim_epoch, RunStatus.SUCCEEDED)
        raise ZeroDivisionError

    assert FlowRun.objects.get().key_state == KeyState.HOLDING
    with pytest.raises(KeyBusy):
        start(refusing, ORDER)


def test_run_that_ends_at_once_frees_the_key(make_flow, start):
    done = {"done": {"type": "end", "outcome": "ok"}}
    flow = make_flow(keyed_flow("refuse", start="done", steps=done))

    runs = [start(flow, ORDER, mode="sync") for _ in range(2)]

    assert [(run.status, run.key_state) for run in runs] == [
        (RunStatus.SUCCEEDED, KeyState.NONE)
    ] * 2


def test_detached_child_takes_no_key(make_flow, start, settle):
    """The parent holds it, and would wait for the child."""
    aside = {
        "type": "action",
        "action": "test.count",
        "detach": True,
        "next": "wait",
    }
    flow = make_flow(
        keyed_flow("refuse", start="aside", steps={"aside": aside, **keyed_flow(None)["steps"]})
    )

    parent = start(flow, ORDER)
    settle()

    parent.refresh_from_db()
    child = FlowRun.objects.get(parent_run=parent)
    assert parent.key_state == KeyState.HOLDING
    assert (child.status, child.key_state) == (RunStatus.SUCCEEDED, KeyState.NONE)


@pytest.mark.django_db(transaction=True)
def test_one_of_many_starts_gets_the_key(refusing, start):
    def attempt(number):
        try:
            return start(refusing, ORDER, idempotency_key=f"request-{number}").pk
        except KeyBusy as error:
            return error.message

    results = _in_threads(attempt, range(50), workers=19)

    assert sorted(results, key=str) == sorted([FlowRun.objects.get().pk, *[BUSY] * 49], key=str)


def test_database_refuses_a_second_holder(refusing, start):
    """The lock keeps starts apart. This is for code that forgets to take it."""
    holder = start(refusing, ORDER)
    other = start(refusing, {"order_id": "8"})

    with pytest.raises(IntegrityError, match="flowrun_key_holder"), transaction.atomic():
        FlowRun.objects.filter(pk=other.pk).update(correlation_key=holder.correlation_key)


# ---------------------------------------------------------------------- without a key


@pytest.mark.parametrize(
    ("_case", "correlation"),
    [("missing", None), ("not_from_the_input", "$.vars.order_id"), ("fixed_text", "orders")],
)
def test_setting_needs_a_correlation(make_flow, _case, correlation):
    with pytest.raises(PublishError) as error:
        make_flow(keyed_flow("refuse", correlation=correlation))

    assert error.value.errors[-1] == (
        "concurrency: refuse needs a correlation that is an input field, such as $.input.order_id"
    )


@pytest.mark.parametrize(
    ("_case", "given", "message"),
    [
        ("omitted", {}, "Must not be empty: the flow allows one run at a time for each value."),
        (
            "null",
            {"order_id": None},
            "Must not be empty: the flow allows one run at a time for each value.",
        ),
        (
            "empty",
            {"order_id": ""},
            "Must not be empty: the flow allows one run at a time for each value.",
        ),
        ("too_long", {"order_id": "7" * 201}, "Must have at most 200 characters."),
    ],
)
def test_start_without_a_usable_key_is_refused(client, refusing, _case, given, message):
    response = _post(client, refusing, {"input": given})

    assert response.status_code == 400
    assert response.json()["error"] == {
        "code": FlowErrorCode.INVALID_INPUT.value,
        "message": "Invalid input.",
        "errors": [{"field": "order_id", "message": message}],
    }
    assert FlowRun.objects.exists() is False


# ------------------------------------------------------------------- the same request


def test_repeated_request_gets_its_run_although_the_key_is_busy(refusing, start):
    first = start(refusing, ORDER, idempotency_key="request")

    assert start(refusing, ORDER, idempotency_key="request").pk == first.pk


@pytest.mark.django_db(transaction=True)
def test_same_request_twice_at_once_gets_one_run(refusing, start):
    together = threading.Barrier(20)
    connection.close()  # it counts towards the 20 that a test may hold

    def attempt(_):
        together.wait(timeout=30)
        return start(refusing, ORDER, idempotency_key="request").pk

    results = _in_threads(attempt, range(20), workers=20)

    assert results == [FlowRun.objects.get().pk] * 20


def test_repeat_that_waited_for_the_lock_gets_the_run(refusing, start, monkeypatch):
    """The first request is saved after the second one looked for it and before it has the lock."""
    real = concurrency.lock_key
    first = []

    def lock_key(*args):
        monkeypatch.setattr(concurrency, "lock_key", real)
        first.append(start(refusing, ORDER, idempotency_key="request"))
        real(*args)

    monkeypatch.setattr(concurrency, "lock_key", lock_key)

    second = start(refusing, ORDER, idempotency_key="request")

    assert [second.pk] == [run.pk for run in first]


# -------------------------------------------------------------------- without the setting


@pytest.mark.parametrize("setting", [None, "allow"])
def test_flow_without_the_setting_takes_no_lock_and_no_query(make_flow, start, scope, setting):
    """The numbers were counted before the setting existed. Four of the last are for the trail."""
    flow = make_flow(keyed_flow(setting))
    start(flow, ORDER)

    with CaptureQueriesContext(connection) as starting:
        run = start(flow, ORDER, idempotency_key="request")
    with CaptureQueriesContext(connection) as cancelling:
        service.cancel_run(scope, run.pk, principal=OPERATOR)
    with CaptureQueriesContext(connection) as ending:
        runner.advance_run(run.pk)

    run.refresh_from_db()
    assert (run.status, run.key_state) == (RunStatus.FAILED, KeyState.NONE)
    assert [len(queries) for queries in (starting, cancelling, ending)] == [6, 7, 17]
    everything = [*starting, *cancelling, *ending]
    assert [query["sql"] for query in everything if "pg_advisory" in query["sql"]] == []


# ----------------------------------------------------------------------------- migrations


@pytest.mark.django_db(transaction=True)
def test_migrations_do_not_rewrite_the_table(make_flow, start):
    run = start(make_flow(keyed_flow(None)), ORDER)
    with tables_as_of(BEFORE):
        before = table_files("rule_engine_flowrun")

    assert table_files("rule_engine_flowrun") == before
    assert len(before) == 1
    run.refresh_from_db()
    assert run.key_state == KeyState.NONE


def test_index_is_built_without_blocking_the_flows(db):
    out = StringIO()
    call_command("sqlmigrate", "rule_engine", "0014_one_holder_per_key", stdout=out)
    lines = [line for line in out.getvalue().splitlines() if line and not line.startswith("--")]

    assert lines == [
        "DROP INDEX CONCURRENTLY IF EXISTS flowrun_key_holder;",
        "CREATE UNIQUE INDEX CONCURRENTLY flowrun_key_holder ON rule_engine_flowrun "
        "(flow_id, correlation_key) WHERE key_state = 'HOLDING';",
    ]
