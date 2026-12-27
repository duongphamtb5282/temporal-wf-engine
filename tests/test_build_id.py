"""The audit names the build of the worker that ran each step with an effect (AD-38, ADR 0056)."""

import threading

import pytest
from django.apps import apps
from django.core.exceptions import ImproperlyConfigured
from django.db import connection
from django.db.migrations.executor import MigrationExecutor
from django.test.utils import CaptureQueriesContext

from flow_common import clock, conf
from flow_core.audit import seal as audit
from flow_core.domain.semantics import trail
from flow_core.domain.semantics.trail import Step, Trail
from flow_core.execution import service
from flow_core.models import FlowAudit, FlowRun, FlowStepRun, ReceiptState, RunStatus, StepReceipt
from flow_legacy import runner

from .conftest import WorkerDied
from .fakes import FakeSender, json_response
from .hooks import OPERATOR
from .migrations_helper import (
    APP,
    migrate_to_latest,
    table_files,
    tables_as_of,
    wait_for_a_blocked_change,
)

BEFORE = "0016_waiting_runs_by_key"
FIRST, SECOND = "a1", "b2"
END = {"type": "end", "outcome": "ok"}
FORWARD, UNDO, CONFIRM = "FORWARD", "COMPENSATION", "CONFIRM"
STEP_TABLE, RECEIPT_TABLE = "rule_engine_flowsteprun", "rule_engine_stepreceipt"


def _request(path, next_step, *, method="POST", **extra):
    return {
        "type": "request",
        "connector": "shop",
        "kind": "rest",
        "method": method,
        "path": path,
        "next": next_step,
        **extra,
    }


def _action(next_step, name="test.write", **extra):
    return {"type": "action", "action": name, "next": next_step, **extra}


def _publish(next_step):
    return {"type": "publish", "topic": "orders.events", "payload": {}, "next": next_step}


REFUND = {
    "type": "request",
    "connector": "shop",
    "kind": "rest",
    "method": "POST",
    "path": "/api/refund",
}
UNWRITE = {"type": "action", "action": "test.unwrite"}
CHARGE = {"start": "charge", "steps": {"charge": _request("/api/charge", "done"), "done": END}}


@pytest.fixture
def deploy(settings):
    """From now on the workers are of this build."""

    def use(build):
        settings.RULE_ENGINE_BUILD_ID = build

    return use


def _builds(run):
    """What the step rows say. The trail has to say the same."""
    rows = [
        (row.step_key, row.kind, row.attempt, row.build_id)
        for row in FlowStepRun.objects.filter(run=run)
    ]
    sealed = audit.read_trail(FlowAudit.objects.get(run_id=run.pk)).steps
    assert [(step.step, step.kind, step.attempt, step.build) for step in sealed] == rows
    return rows


# ------------------------------------------------------------------------------- which build


@pytest.mark.parametrize("semantics_version", [1, 2])
def test_each_effect_names_the_build_that_ran_it(
    connector, make_flow, start, settle, time_travel, deploy, semantics_version
):
    definition = {
        "start": "write",
        "steps": {
            "write": _action("charge", compensate=UNWRITE),
            "charge": _request("/api/charge", "tell", compensate=REFUND),
            "tell": _publish("pause"),
            "pause": {"type": "delay", "seconds": 60, "next": "write_2"},
            "write_2": _action("charge_2"),
            "charge_2": _request("/api/charge", "tell_2"),
            "tell_2": _publish("fail"),
            "fail": _action("done", "test.leak"),
            "done": END,
        },
    }
    flow = make_flow(definition, semantics_version=semantics_version)
    deploy(FIRST)
    run = start(flow)
    settle()
    deploy(SECOND)
    time_travel(60)
    settle()

    run.refresh_from_db()
    assert run.status == RunStatus.COMPENSATED
    assert _builds(run) == [
        ("write", FORWARD, 1, FIRST),
        ("charge", FORWARD, 1, FIRST),
        ("tell", FORWARD, 1, FIRST),
        ("pause", FORWARD, 1, ""),
        ("write_2", FORWARD, 1, SECOND),
        ("charge_2", FORWARD, 1, SECOND),
        ("tell_2", FORWARD, 1, SECOND),
        ("fail", FORWARD, 1, SECOND),
        ("charge", UNDO, 1, SECOND),
        ("write", UNDO, 1, SECOND),
    ]


def test_each_attempt_names_its_own_build(connector, make_flow, start, settle, time_travel, deploy):
    retry = {"max_attempts": 2, "initial_delay_seconds": 10, "jitter": 0}
    refund = {**REFUND, "retry": retry}
    charge = _request("/api/charge", "fail", idempotent=True, retry=retry, compensate=refund)
    steps = {"charge": charge, "fail": _action("done", "test.leak"), "done": END}
    down, ok = json_response(503, {}), json_response(200, {})
    FakeSender.queue.extend([down, ok, down, ok])
    flow = make_flow({"start": "charge", "steps": steps})
    deploy(FIRST)
    run = start(flow)
    settle()
    deploy(SECOND)
    time_travel(10)
    settle()
    deploy("c3")
    time_travel(10)
    settle()

    assert _builds(run) == [
        ("charge", FORWARD, 1, FIRST),
        ("charge", FORWARD, 2, SECOND),
        ("fail", FORWARD, 1, SECOND),
        ("charge", UNDO, 1, SECOND),
        ("charge", UNDO, 2, "c3"),
    ]


def test_steps_without_an_effect_name_no_build(connector, make_flow, start, settle, deploy):
    deploy(FIRST)
    definition = {
        "start": "sum",
        "steps": {
            "sum": {"type": "compute", "set": {"x": "1"}, "next": "decide"},
            "decide": {
                "type": "decision",
                "cases": [{"when": {"var": "x", "op": "eq", "value": 1}, "goto": "load"}],
                "default": "done",
            },
            "load": _request("/api/load", "fork", method="GET"),
            "fork": {
                "type": "parallel",
                "branches": {"a": {"start": "write"}, "b": {"start": "sum_2"}},
                "next": "done",
            },
            "write": _action("joined"),
            "joined": {"type": "branch_end"},
            "sum_2": {"type": "compute", "set": {"x": "2"}, "next": "joined_2"},
            "joined_2": {"type": "branch_end"},
            "done": END,
        },
    }
    run = start(make_flow(definition))
    settle()

    assert _builds(run) == [
        ("sum", FORWARD, 1, ""),
        ("decide", FORWARD, 1, ""),
        ("load", FORWARD, 1, ""),
        ("fork", FORWARD, 0, ""),
        ("write", FORWARD, 1, FIRST),
        ("joined", FORWARD, 1, ""),
        ("sum_2", FORWARD, 1, ""),
        ("joined_2", FORWARD, 1, ""),
        ("fork", FORWARD, 1, ""),
        ("done", FORWARD, 1, ""),
    ]


def test_detached_step_is_named_in_the_run_that_does_it(make_flow, start, settle, deploy):
    deploy(FIRST)
    flow = make_flow(
        {"start": "aside", "steps": {"aside": _action("done", detach=True), "done": END}}
    )
    run = start(flow, mode="async")
    runner.advance_run(run.pk)
    deploy(SECOND)
    settle()

    child = FlowRun.objects.get(parent_run=run)
    assert _builds(run) == [("aside", FORWARD, 1, ""), ("done", FORWARD, 1, "")]
    assert _builds(child) == [("aside", FORWARD, 1, SECOND)]


@pytest.mark.parametrize(
    ("_case", "found", "expected"),
    [
        ("found", 200, [("charge", CONFIRM, 1, ""), ("charge", UNDO, 1, FIRST)]),
        ("nothing_to_undo", 404, [("charge", UNDO, 1, FIRST)]),
    ],
)
def test_question_before_an_undo_names_no_build(
    connector, make_flow, start, settle, deploy, _case, found, expected
):
    deploy(FIRST)
    charge = _request(
        "/api/charge",
        "done",
        save={"id": "$.response.body.id"},
        confirm={"path": "/api/find"},
        compensate={**REFUND, "body": {"id": "$.vars.id"}},
    )
    FakeSender.queue.extend(
        [
            json_response(503, {}),
            json_response(404, {}),
            json_response(found, {"id": 7}),
            json_response(200, {}),
        ]
    )
    run = start(make_flow({"start": "charge", "steps": {"charge": charge, "done": END}}))
    settle()

    assert _builds(run) == [("charge", FORWARD, 1, FIRST), *expected]


# ------------------------------------------------------------------------------- lost workers


def _finish_on_second_build(run, settle, time_travel, deploy):
    deploy(SECOND)
    time_travel(conf.get("STALE_CLAIM_SECONDS") + 1)
    settle()
    return _builds(run)[0]


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize(
    ("_case", "extra", "answers", "status", "expected"),
    [
        ("not_sent_again", {}, [], "FAILED", FIRST),
        ("sent_again", {"idempotent": True}, [200], "SUCCEEDED", SECOND),
        ("confirmed", {"confirm": {"path": "/api/find"}}, [200], "SUCCEEDED", FIRST),
    ],
)
def test_request_of_a_lost_worker_names_the_build_that_sent_it(
    connector, make_flow, start, settle, time_travel, deploy, die,
    _case, extra, answers, status, expected,
):  # fmt: skip
    charge = {**CHARGE["steps"]["charge"], **extra}
    flow = make_flow({"start": "charge", "steps": {"charge": charge, "done": END}})
    FakeSender.queue.extend(json_response(code, {}) for code in [200, *answers])
    die(reached=True)
    deploy(FIRST)
    run = start(flow, mode="async")
    with pytest.raises(WorkerDied):
        settle()

    assert _finish_on_second_build(run, settle, time_travel, deploy) == (
        "charge",
        FORWARD,
        1,
        expected,
    )
    assert run.steps.get(step_key="charge").status == status


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize(
    ("_case", "sent_by", "expected"),
    [("this_release", FIRST, FIRST), ("previous_release", "", "unknown")],
)
def test_answer_that_a_lost_worker_got_names_its_build(
    connector, make_flow, start, settle, time_travel, deploy, monkeypatch, _case, sent_by, expected
):
    """It wrote the answer in the receipt, and died before it recorded the step."""
    flow = make_flow(CHARGE)
    deploy(FIRST)
    run = start(flow, mode="async")

    def lost(*args, **kwargs):
        raise WorkerDied

    with monkeypatch.context() as patch:
        patch.setattr(runner, "_succeed_step", lost)
        with pytest.raises(WorkerDied):
            settle()
    receipt = StepReceipt.objects.get()
    assert (receipt.state, receipt.build_id) == (ReceiptState.DONE, FIRST)
    StepReceipt.objects.update(build_id=sent_by)

    found = _finish_on_second_build(run, settle, time_travel, deploy)

    assert found == ("charge", FORWARD, 1, expected)
    assert len(FakeSender.calls) == 1


def _die_while_charging(definition, *, make_flow, start, settle, deploy, die):
    flow = make_flow(definition)
    die(reached=True, path="/api/charge")
    deploy(FIRST)
    run = start(flow, mode="async")
    with pytest.raises(WorkerDied):
        settle()
    deploy(SECOND)
    return run


def _sealed(run):
    found = audit.read_trail(FlowAudit.objects.get(run_id=run.pk))
    return [(step.step, step.kind, step.status, step.build) for step in found.steps]


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("change", ["connector_removed", "method_forbidden"])
def test_request_that_is_not_sent_again_names_the_build_that_sent_it(
    connector, make_flow, start, settle, time_travel, deploy, die, change
):
    """The second worker wants to send it again, but it never leaves."""
    charge = {**CHARGE["steps"]["charge"], "idempotent": True}
    definition = {"start": "charge", "steps": {"charge": charge, "done": END}}
    run = _die_while_charging(
        definition, make_flow=make_flow, start=start, settle=settle, deploy=deploy, die=die
    )
    if change == "connector_removed":
        connector.delete()
    else:
        type(connector).objects.update(allowed_methods=["GET"])

    assert _finish_on_second_build(run, settle, time_travel, deploy) == (
        "charge",
        FORWARD,
        1,
        FIRST,
    )
    assert len(FakeSender.calls) == 1


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("undone", [True, False], ids=["undone", "not_undone"])
@pytest.mark.parametrize(
    ("ending", "error"),
    [
        ("deadline", "RUN_DEADLINE_EXCEEDED"),
        ("cancel", "RUN_CANCELLED"),
        ("abandoned", "RUN_ABANDONED"),
    ],
)
def test_run_that_ends_before_the_step_is_recorded_names_the_sender(
    connector, make_flow, start, settle, time_travel, deploy, die, settings, scope,
    ending, error, undone,
):  # fmt: skip
    charge = _request("/api/charge", "done", **({"compensate": REFUND} if undone else {}))
    steps = {"write": _action("charge"), "charge": charge, "done": END}
    run = _die_while_charging(
        {"start": "write", "steps": steps},
        make_flow=make_flow, start=start, settle=settle, deploy=deploy, die=die,
    )  # fmt: skip
    wait = conf.get("STALE_CLAIM_SECONDS") + 1
    if ending == "deadline":
        wait = (run.deadline_at - clock.now()).total_seconds() + 1
    elif ending == "cancel":
        service.cancel_run(scope, run.pk, principal=OPERATOR)
    else:
        settings.RULE_ENGINE_MAX_REQUEUES = 0
    time_travel(wait)
    settle()

    run.refresh_from_db()
    status = RunStatus.COMPENSATED if undone else RunStatus.FAILED
    assert (run.status, run.error_code) == (status, error)
    undo = [("charge", UNDO, "SUCCEEDED", SECOND)] if undone else []
    assert _sealed(run) == [
        ("write", FORWARD, "SUCCEEDED", FIRST),
        ("charge", FORWARD, trail.UNKNOWN, FIRST),
        *undo,
    ]


@pytest.fixture
def one_branch_at_a_time(settings):
    """A worker does not claim the sibling together with the branch that charges."""
    settings.RULE_ENGINE_CLAIM_BATCH_SIZE = 1


def _fork(charge, sibling, policy):
    return {
        "start": "fork",
        "steps": {
            "fork": {
                "type": "parallel",
                "branches": {"a": {"start": "charge"}, "b": {"start": "sibling"}},
                "join": {"policy": policy},
                "next": "done",
            },
            "charge": charge,
            "sibling": sibling,
            "end_a": {"type": "branch_end"},
            "end_b": {"type": "branch_end"},
            "done": END,
        },
    }


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("undone", [True, False], ids=["undone", "not_undone"])
def test_branch_that_ends_because_of_its_sibling_names_the_sender(
    connector, one_branch_at_a_time, make_flow, start, settle, time_travel, deploy, die, undone
):
    charge = _request("/api/charge", "end_a", **({"compensate": REFUND} if undone else {}))
    run = _die_while_charging(
        _fork(charge, _action("end_b", "test.leak"), "all"),
        make_flow=make_flow, start=start, settle=settle, deploy=deploy, die=die,
    )  # fmt: skip
    settle()
    time_travel(conf.get("STALE_CLAIM_SECONDS") + 1)
    settle()
    time_travel(conf.get("DRAIN_POLL_SECONDS") + 1)
    settle()

    run.refresh_from_db()
    assert run.status == (RunStatus.COMPENSATED if undone else RunStatus.FAILED)
    assert run.requeues == 0
    undo = [("charge", UNDO, "SUCCEEDED", SECOND)] if undone else []
    assert _sealed(run) == [
        ("fork", FORWARD, "FORKED", ""),
        ("charge", FORWARD, trail.UNKNOWN, FIRST),
        ("sibling", FORWARD, "FAILED", SECOND),
        ("fork", FORWARD, "FAILED", ""),
        *undo,
    ]


@pytest.mark.django_db(transaction=True)
def test_request_still_under_way_when_the_run_ends_names_its_build(
    connector, one_branch_at_a_time, make_flow, start, settle, deploy, on_send
):
    """The run does not wait for a branch it does not need."""
    deploy(FIRST)

    def finish_meanwhile(send):
        settle()
        return send()

    on_send(finish_meanwhile, path="/api/charge")
    run = start(make_flow(_fork(_request("/api/charge", "end_a"), _action("end_b"), "any")))
    settle()

    run.refresh_from_db()
    assert run.status == RunStatus.SUCCEEDED
    assert _sealed(run)[:2] == [
        ("fork", FORWARD, "FORKED", ""),
        ("charge", FORWARD, trail.UNKNOWN, FIRST),
    ]


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize(
    ("state", "sent_by", "expected"),
    [
        (ReceiptState.DONE, FIRST, [("SUCCEEDED", FIRST)]),
        (ReceiptState.SENT, "", [("UNKNOWN", "unknown")]),
        (ReceiptState.VOID, FIRST, []),
    ],
)
def test_unrecorded_request_is_listed_with_what_is_known(
    connector, make_flow, start, settle, time_travel, deploy, die, scope, state, sent_by, expected
):
    """Its worker may have written the answer down, or be of an older release. A request that
    certainly had no effect is not listed."""
    run = _die_while_charging(
        CHARGE, make_flow=make_flow, start=start, settle=settle, deploy=deploy, die=die
    )
    StepReceipt.objects.update(state=state, build_id=sent_by)
    service.cancel_run(scope, run.pk, principal=OPERATOR)
    time_travel(conf.get("STALE_CLAIM_SECONDS") + 1)
    settle()

    assert [(status, build) for _, _, status, build in _sealed(run)] == expected


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize(("_case", "lost", "queries"), [("usual", False, 0), ("lost", True, 1)])
def test_receipts_are_only_read_if_a_worker_was_lost(
    connector, make_flow, start, settle, time_travel, deploy, die, monkeypatch, _case, lost, queries
):
    seal, found = audit.seal, []

    def count(run):
        with CaptureQueriesContext(connection) as captured:
            seal(run)
        found.extend(q["sql"] for q in captured if RECEIPT_TABLE in q["sql"])

    monkeypatch.setattr(audit, "seal", count)
    if lost:
        run = _die_while_charging(
            CHARGE, make_flow=make_flow, start=start, settle=settle, deploy=deploy, die=die
        )
        time_travel(conf.get("STALE_CLAIM_SECONDS") + 1)
    else:
        run = start(make_flow(CHARGE))
    settle()

    assert FlowAudit.objects.filter(run_id=run.pk).exists() is True
    assert len(found) == queries


# ------------------------------------------------------------------------------- the setting


@pytest.mark.parametrize("value", ["missing", "", None])
def test_build_is_unknown_without_the_setting(make_flow, start, settings, value):
    if value == "missing":
        assert not hasattr(settings, "RULE_ENGINE_BUILD_ID")
    else:
        settings.RULE_ENGINE_BUILD_ID = value

    run = start(make_flow({"start": "write", "steps": {"write": _action("done"), "done": END}}))

    assert (run.status, run.outcome) == (RunStatus.SUCCEEDED, "ok")
    assert _builds(run) == [("write", FORWARD, 1, "unknown"), ("done", FORWARD, 1, "")]


def test_longest_build_id_is_kept(make_flow, start, deploy):
    longest = "x" * conf.MAX_BUILD_ID_LENGTH
    deploy(longest)
    apps.get_app_config(APP).ready()

    run = start(make_flow({"start": "write", "steps": {"write": _action("done"), "done": END}}))

    assert _builds(run)[0] == ("write", FORWARD, 1, longest)


@pytest.mark.parametrize(
    ("_case", "value"),
    [
        ("too_long", "x" * (conf.MAX_BUILD_ID_LENGTH + 1)),
        ("line_break", "a1\n"),
        ("only_a_space", " "),
        ("zero_byte", "a\0"),
        ("not_ascii", "b\u00fcild"),
        ("number", 0),
    ],
)
def test_process_does_not_start_with_a_bad_build_id(deploy, _case, value):
    deploy(value)

    with pytest.raises(ImproperlyConfigured) as error:
        apps.get_app_config(APP).ready()

    assert str(error.value) == (
        "RULE_ENGINE_BUILD_ID must be a text of at most 200 visible ASCII characters."
    )


# ------------------------------------------------------------------------------- the trail


def test_trail_stores_each_build_once():
    """Two bytes for each step with an effect, and each build once with its length."""

    def size(*builds):
        steps = tuple(Step("s", "SUCCEEDED", next_step="s", build=build) for build in builds)
        return len(trail.encode(Trail(steps=steps)))

    assert size(*[FIRST] * 8) - size(*[""] * 8) == 8 * 2 + 1 + len(FIRST)
    assert size(*[FIRST] * 4, *[SECOND] * 4) - size(*[FIRST] * 8) == 1 + len(SECOND)


# ------------------------------------------------------------------------------- the deploy


@pytest.mark.django_db(transaction=True)
def test_step_of_the_previous_release_names_no_build(make_flow, start, settle, time_travel, deploy):
    """Its workers go on after the migration and do not know the columns."""
    pause = {"type": "delay", "seconds": 60, "next": "done"}
    run = start(make_flow({"start": "pause", "steps": {"pause": pause, "done": END}}))
    settle()
    old = MigrationExecutor(connection).loader.project_state((APP, BEFORE)).apps
    row = {"run_id": run.pk, "step_key": "write"}
    old.get_model(APP, "FlowStepRun").objects.create(**row, status="SUCCEEDED")
    old.get_model(APP, "StepReceipt").objects.create(**row, state="DONE")
    deploy(SECOND)
    time_travel(60)
    settle()

    assert ("write", FORWARD, 1, "") in _builds(run)
    assert StepReceipt.objects.get().build_id == ""


@pytest.mark.django_db(transaction=True)
def test_migration_keeps_the_rows_and_does_not_rewrite_them(make_flow, start, deploy):
    deploy(FIRST)
    run = start(make_flow({"start": "write", "steps": {"write": _action("done"), "done": END}}))
    with tables_as_of(BEFORE):
        files = table_files(STEP_TABLE, RECEIPT_TABLE)

    assert list(run.steps.values_list("step_key", "build_id")) == [("write", ""), ("done", "")]
    assert table_files(STEP_TABLE, RECEIPT_TABLE) == files


@pytest.mark.django_db(transaction=True)
def test_migration_does_not_deadlock_with_a_failing_run(make_flow, start):
    """A failing run records its step, and then reads the receipts in the same transaction."""
    run = start(make_flow({"start": "done", "steps": {"done": END}}))
    other = connection.copy()
    errors = []

    def migrate():
        try:
            migrate_to_latest()
        except Exception as error:  # noqa: BLE001 - handed to the test
            errors.append(error)
        finally:
            connection.close()

    try:
        with tables_as_of(BEFORE):
            migration = threading.Thread(target=migrate)
            with other.cursor() as cursor:
                cursor.execute("BEGIN")
                cursor.execute(
                    f"UPDATE {STEP_TABLE} SET duration_ms = 7 WHERE run_id = %s", [run.pk]
                )
                migration.start()
                wait_for_a_blocked_change(cursor)
                cursor.execute(f"SELECT count(*) FROM {RECEIPT_TABLE}")
                cursor.execute("COMMIT")
            migration.join(timeout=20)
    finally:
        other.close()

    assert errors == []
    assert run.steps.values_list("duration_ms", "build_id").get() == (7, "")
