"""A version keeps the behaviour it was published with (AD-13)."""

import threading
from io import StringIO

import pytest
from django.core.management import call_command
from django.db import connection

from flow_common.errors import ImmutableVersionError
from flow_core.domain.semantics import versions
from flow_core.execution import service
from flow_core.models import FlowRun, FlowVersion, RunStatus, StepKind, VersionStatus

from . import hooks
from .fakes import FakeSender, json_response
from .migrations_helper import (
    migrate_to_latest,
    table_files,
    tables_as_of,
    wait_for_a_blocked_change,
)
from .second_person import publish, publish_draft

BEFORE = "0006_connector_require_auth"
MIGRATION = "0007_semantics_version"
TABLES = ("rule_engine_flowrun", "rule_engine_flowversion")
SIMPLE = {"start": "e", "steps": {"e": {"type": "end", "outcome": "ok"}}}


def test_version_and_run_keep_the_number_they_started_with(make_flow, start, monkeypatch):
    monkeypatch.setattr(versions, "LATEST", 1)
    flow = make_flow(SIMPLE)
    old_version, old_run = flow.active_version, start(flow)

    monkeypatch.setattr(versions, "LATEST", 2)
    new_version = publish(flow, SIMPLE)
    new_run = start(flow)

    old_version.refresh_from_db()
    old_run.refresh_from_db()
    assert (old_version.semantics_version, old_run.semantics_version) == (1, 1)
    assert (new_version.semantics_version, new_run.semantics_version) == (2, 2)
    assert new_run.version_id == new_version.pk


def test_run_takes_the_number_of_its_version_not_the_newest(make_flow, start, monkeypatch):
    monkeypatch.setattr(versions, "LATEST", 1)
    flow = make_flow(SIMPLE)
    monkeypatch.setattr(versions, "LATEST", 2)

    assert start(flow).semantics_version == 1


def test_versions_published_now_have_the_second_number(make_flow, start):
    flow = make_flow(SIMPLE)

    assert (flow.active_version.semantics_version, start(flow).semantics_version) == (2, 2)


def test_version_set_back_to_draft_keeps_its_number(make_flow, monkeypatch):
    monkeypatch.setattr(versions, "LATEST", 1)
    version = make_flow(SIMPLE).active_version
    monkeypatch.setattr(versions, "LATEST", 2)
    version.status = VersionStatus.DRAFT
    version.save()

    publish_draft(version.flow)

    version.refresh_from_db()
    assert (version.status, version.semantics_version) == (VersionStatus.PUBLISHED, 1)


def test_detached_run_has_the_number_of_its_parent(make_flow, start, settle, monkeypatch):
    monkeypatch.setattr(versions, "LATEST", 7)
    flow = make_flow(
        {
            "start": "aside",
            "steps": {
                "aside": {
                    "type": "action",
                    "action": "test.reserve",
                    "with": {"sku": "a", "quantity": 1},
                    "detach": True,
                    "next": "e",
                },
                "e": {"type": "end", "outcome": "ok"},
            },
        }
    )
    run = start(flow)
    settle()

    assert FlowRun.objects.get(parent_run=run).semantics_version == 7


@pytest.mark.parametrize("change", [FlowVersion.save, service.publish_version])
def test_number_of_a_published_version_cannot_change(make_flow, change):
    version = make_flow(SIMPLE).active_version
    published_with = version.semantics_version
    version.semantics_version = published_with + 1

    with pytest.raises(ImmutableVersionError):
        change(version)

    version.refresh_from_db()
    assert version.semantics_version == published_with


def test_publishing_an_older_version_again_keeps_its_number(make_flow, monkeypatch):
    monkeypatch.setattr(versions, "LATEST", 1)
    flow = make_flow(SIMPLE)
    old = flow.active_version
    monkeypatch.setattr(versions, "LATEST", 2)
    publish(flow, SIMPLE)
    old.refresh_from_db()

    service.publish_version(old)

    flow.refresh_from_db()
    assert flow.active_version_id == old.pk
    assert flow.active_version.semantics_version == 1


# ------------------------------------------------------------------------------ migration


def _call(next_step, **extra):
    return {
        "type": "request",
        "connector": "shop",
        "kind": "rest",
        "method": "GET",
        "path": "/api/x",
        "retry": {"max_attempts": 2, "initial_delay_seconds": 10, "jitter": 0},
        "next": next_step,
        **extra,
    }


def _reserve(sku, next_step):
    return {
        "type": "action",
        "action": "test.reserve",
        "with": {"sku": sku, "quantity": 1},
        "compensate": {
            "type": "request",
            "connector": "shop",
            "kind": "rest",
            "method": "POST",
            "path": f"/api/undo/{sku}",
            "retry": {"max_attempts": 3, "initial_delay_seconds": 10, "jitter": 0},
        },
        "next": next_step,
    }


OPEN_RUN = {
    "output": {"v": "$.vars.v"},
    "start": "first",
    "steps": {
        "first": _reserve("a", "second"),
        "second": _reserve("b", "wait"),
        "wait": {
            "type": "await_signal",
            "signal": "go",
            "send_permission": "",
            "next": "call",
        },
        "call": _call("done", save={"v": "$.response.body.v"}),
        "done": {"type": "end", "outcome": "ok"},
    },
}
DOWN, OK = json_response(503, {}), json_response(200, {"v": 1})


@pytest.fixture
def open_runs(connector, make_flow, start, settle, principal):
    """Runs stopped at four different places, by name."""

    def create():
        flow = make_flow(OPEN_RUN)

        def signal(run):
            service.send_signal(run.scope, run.pk, "go", {}, principal=principal)

        waiting, retrying, undoing = start(flow), start(flow), start(flow)
        settle()
        signal(retrying)
        FakeSender.push(DOWN)
        settle()
        service.cancel_run(undoing.scope, undoing.pk, principal=hooks.OPERATOR)
        FakeSender.push(DOWN)
        settle()
        pending = start(flow)
        runs = {"pending": pending, "waiting": waiting, "retrying": retrying, "undoing": undoing}
        for run in runs.values():
            run.refresh_from_db()
        assert {name: run.status for name, run in runs.items()} == {
            "pending": RunStatus.PENDING,
            "waiting": RunStatus.WAITING,
            "retrying": RunStatus.WAITING,
            "undoing": RunStatus.COMPENSATING,
        }
        return runs

    def finish(runs, time_travel):
        FakeSender.default = OK
        time_travel(11)
        settle()
        signal_to = [runs["pending"], runs["waiting"]]
        for run in signal_to:
            service.send_signal(run.scope, run.pk, "go", {}, principal=principal)
        settle()
        return {name: _ending(run) for name, run in runs.items()}

    return create, finish


def _ending(run):
    run.refresh_from_db()
    undone = run.steps.filter(kind=StepKind.COMPENSATION).order_by("pk")
    return (
        run.status,
        run.outcome,
        run.output,
        run.error_code,
        list(undone.values_list("step_key", "attempt", "status")),
    )


@pytest.mark.django_db(transaction=True)
def test_open_runs_finish_as_if_there_had_been_no_migration(open_runs, time_travel, monkeypatch):
    monkeypatch.setattr(versions, "LATEST", 1)
    create, finish = open_runs
    without = finish(create(), time_travel)
    FakeSender.reset()

    runs = create()
    with tables_as_of(BEFORE):
        pass
    migrated = finish(runs, time_travel)

    assert migrated == without
    assert migrated["undoing"][0] == RunStatus.COMPENSATED
    assert [row[0] for row in migrated["undoing"][4]] == ["second", "second", "first"]
    assert {migrated[name][0] for name in ("pending", "waiting", "retrying")} == {"SUCCEEDED"}
    assert set(FlowVersion.objects.values_list("semantics_version", flat=True)) == {1}
    assert set(FlowRun.objects.values_list("semantics_version", flat=True)) == {1}


@pytest.mark.django_db(transaction=True)
def test_migration_does_not_rewrite_the_tables(make_flow, start):
    start(make_flow(SIMPLE))
    with tables_as_of(BEFORE):
        before = table_files(*TABLES)

    assert len(before) == len(TABLES)
    assert table_files(*TABLES) == before


def test_migration_only_adds_columns_with_a_constant_default(db):
    """The default stays in the database: workers of the previous release still insert rows
    while a rolling deploy runs, and they do not know the column."""
    out = StringIO()
    call_command("sqlmigrate", "rule_engine", MIGRATION, stdout=out)
    lines = [line for line in out.getvalue().splitlines() if line and not line.startswith("--")]

    change = "ADD COLUMN IF NOT EXISTS semantics_version smallint DEFAULT 1 NOT NULL"
    assert lines == [
        line
        for table in ("rule_engine_flowversion", "rule_engine_flowrun")
        for line in (
            "SET lock_timeout = '5s';",
            f"ALTER TABLE {table} {change};",
            "RESET lock_timeout;",
        )
    ]


@pytest.mark.django_db(transaction=True)
def test_migration_does_not_deadlock_with_a_running_flow(make_flow, start):
    """A flow locks its run and then, through the foreign key, its version."""
    run = start(make_flow(SIMPLE))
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
                    "UPDATE rule_engine_flowrun SET outcome = 'x' WHERE id = %s", [run.pk]
                )
                migration.start()
                wait_for_a_blocked_change(cursor)
                cursor.execute(
                    "SELECT 1 FROM rule_engine_flowversion WHERE id = %s FOR KEY SHARE",
                    [run.version_id],
                )
                cursor.execute("COMMIT")
            migration.join(timeout=20)
    finally:
        other.close()

    assert errors == []
    run.refresh_from_db()
    assert (run.outcome, run.semantics_version) == ("x", 1)
