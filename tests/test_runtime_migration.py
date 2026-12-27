"""The columns and constraints for runtimes appear while the previous release works (TMP-01)."""

import pytest
from django.db import IntegrityError, connection, transaction
from django.db.migrations.executor import MigrationExecutor
from django.db.migrations.recorder import MigrationRecorder

from rule_engine import clock
from rule_engine.models import (
    Flow,
    FlowRun,
    FlowSignal,
    ReceiptState,
    RuntimeOutage,
    StepKind,
    StepReceipt,
)

from .migrations_helper import APP, migrate_to, migrate_to_latest, table_files, tables_as_of
from .runtimes import REMOTE

BEFORE = "0025_restore_action"
BEFORE_CONSTRAINT = "0031_runtime_outage"
TABLES = [
    "rule_engine_flow",
    "rule_engine_flowrun",
    "rule_engine_flowsignal",
    "rule_engine_stepreceipt",
]
WAITING = {
    "start": "wait",
    "steps": {
        "wait": {"type": "await_signal", "signal": "go", "next": "done"},
        "done": {"type": "end", "outcome": "ok"},
    },
}
OLD_CONSTRAINT = "stepreceipt_run_branch_step_attempt"
NEW_CONSTRAINT = "stepreceipt_run_branch_step_kind_attempt"

committed = pytest.mark.django_db(transaction=True)


@pytest.fixture
def run(make_flow, start):
    return start(make_flow(WAITING))


@pytest.fixture
def previous_release():
    """The models of the previous release, on the tables as they are now."""
    return MigrationExecutor(connection).loader.project_state((APP, BEFORE)).apps


def _receipt(run, **values):
    return StepReceipt.objects.create(
        **{"run": run, "step_key": "ship", "state": ReceiptState.DONE, **values}
    )


def _constraints():
    """The unique constraints of the receipts, and whether each index is valid."""
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT c.conname, i.indisvalid FROM pg_constraint c"
            " JOIN pg_index i ON i.indexrelid = c.conindid"
            " WHERE c.contype = 'u' AND c.conrelid = 'rule_engine_stepreceipt'::regclass"
        )
        return dict(cursor.fetchall())


# ------------------------------------------------------------------------------- the deploy


@committed
def test_rows_of_the_previous_release_belong_to_postgres(run, previous_release):
    old_run = previous_release.get_model(APP, "FlowRun").objects.values().get(pk=run.pk)
    del old_run["id"]
    copy = previous_release.get_model(APP, "FlowRun").objects.create(**old_run)
    previous_release.get_model(APP, "Flow").objects.create(scope="acme", slug="old")
    row = {"run_id": copy.pk, "name": "go", "dedupe_key": "1"}
    signal = previous_release.get_model(APP, "FlowSignal").objects.create(**row)
    previous_release.get_model(APP, "StepReceipt").objects.create(
        run_id=copy.pk, step_key="ship", state="SENT"
    )

    stored = FlowRun.objects.get(pk=copy.pk)
    assert (stored.runtime, stored.runtime_run_id) == ("postgres", "")
    assert (stored.runtime_ack_at, stored.cancel_ack_at) == (None, None)
    assert Flow.objects.get(slug="old").runtime == "postgres"
    assert FlowSignal.objects.get(pk=signal.pk).runtime_ack_at is None
    assert StepReceipt.objects.get().kind == StepKind.FORWARD


@committed
def test_previous_release_still_cannot_write_a_receipt_twice(run, previous_release):
    receipts = previous_release.get_model(APP, "StepReceipt").objects
    receipts.create(run_id=run.pk, step_key="ship", state="SENT")

    with pytest.raises(IntegrityError, match=NEW_CONSTRAINT):
        receipts.create(run_id=run.pk, step_key="ship", state="SENT")

    assert StepReceipt.objects.count() == 1


@committed
def test_existing_rows_get_the_defaults_and_are_not_rewritten(run):
    _receipt(run)
    with tables_as_of(BEFORE):
        files = table_files(*TABLES)

    assert table_files(*TABLES) == files
    assert Flow.objects.get().runtime == "postgres"
    assert FlowRun.objects.get().runtime == "postgres"
    assert StepReceipt.objects.get().kind == StepKind.FORWARD


# ----------------------------------------------------------------------------- the way back


@committed
def test_way_back_keeps_only_receipts_that_the_previous_release_understands(run):
    _receipt(run)
    _receipt(run, kind=StepKind.COMPENSATION)
    _receipt(run, step_key="pack", state=ReceiptState.ABANDONED)

    with tables_as_of(BEFORE), connection.cursor() as cursor:
        cursor.execute("SELECT step_key, state FROM rule_engine_stepreceipt ORDER BY id")
        rows = cursor.fetchall()
        constraints = _constraints()

    assert rows == [("ship", ReceiptState.DONE), ("pack", ReceiptState.VOID)]
    assert constraints == {OLD_CONSTRAINT: True}
    assert _constraints() == {NEW_CONSTRAINT: True}


# ----------------------------------------------------------------------- stopping and again


@committed
def test_constraint_is_built_again_after_a_failure(run):
    """A build that failed leaves an index that is not valid. The old constraint still holds."""
    try:
        migrate_to(BEFORE_CONSTRAINT)
        with connection.cursor() as cursor:
            cursor.execute(
                f"CREATE UNIQUE INDEX {NEW_CONSTRAINT} ON rule_engine_stepreceipt (run_id)"
            )
        between = _constraints()
    finally:
        migrate_to_latest()

    assert between == {OLD_CONSTRAINT: True}
    assert _constraints() == {NEW_CONSTRAINT: True}
    _receipt(run)
    _receipt(run, attempt=2)


@committed
def test_columns_are_added_again_where_it_stopped(run):
    try:
        migrate_to(BEFORE)
        with connection.cursor() as cursor:
            cursor.execute(
                "ALTER TABLE rule_engine_flow"
                " ADD COLUMN runtime varchar(64) DEFAULT 'postgres' NOT NULL"
            )
    finally:
        migrate_to_latest()

    applied = MigrationRecorder(connection).applied_migrations()
    assert (APP, "0030_runtime_of_flows_and_runs") in applied
    assert Flow.objects.get().runtime == "postgres"


# --------------------------------------------------------------------------- the constraints


def test_attempt_has_one_receipt_of_each_kind(run):
    for kind in StepKind:
        _receipt(run, kind=kind)

    for kind in StepKind:
        with pytest.raises(IntegrityError, match=NEW_CONSTRAINT), transaction.atomic():
            _receipt(run, kind=kind)

    assert StepReceipt.objects.count() == len(StepKind)


def test_runtime_has_one_open_outage(db):
    now = clock.now()
    RuntimeOutage.objects.create(runtime=REMOTE, started_at=now, ended_at=now)
    RuntimeOutage.objects.create(runtime=REMOTE, started_at=now)
    RuntimeOutage.objects.create(runtime="temporal:us-1", started_at=now)

    with pytest.raises(IntegrityError, match="runtimeoutage_one_open"), transaction.atomic():
        RuntimeOutage.objects.create(runtime=REMOTE, started_at=now)

    assert RuntimeOutage.objects.filter(runtime=REMOTE, ended_at__isnull=True).count() == 1
