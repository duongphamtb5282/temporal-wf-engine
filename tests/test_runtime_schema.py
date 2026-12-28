"""What the database itself enforces: one receipt of each kind per attempt, one open outage, and the
defaults of columns that a row may be written without (TMP-01)."""

import pytest
from django.db import IntegrityError, connection, transaction

from flow_common import clock
from flow_core.models import (
    ReceiptState,
    RuntimeOutage,
    StepKind,
    StepReceipt,
)

from .runtimes import REMOTE

WAITING = {
    "start": "wait",
    "steps": {
        "wait": {"type": "await_signal", "signal": "go", "next": "done"},
        "done": {"type": "end", "outcome": "ok"},
    },
}
CONSTRAINT = "stepreceipt_run_branch_step_kind_attempt"
# Column defaults in the database, as information_schema shows them.
DEFAULTS = {
    ("flow_core_flow", "runtime"): "'postgres'::character varying",
    ("flow_core_flowrun", "runtime"): "'postgres'::character varying",
    ("flow_core_flowrun", "runtime_run_id"): "''::character varying",
    ("flow_core_flowrun", "key_state"): "''::character varying",
    ("flow_core_flowrun", "needs_attention"): "false",
    ("flow_core_flowrun", "semantics_version"): "1",
    ("flow_core_flowversion", "semantics_version"): "1",
    ("flow_core_flowversion", "submitted_by_kind"): "''::character varying",
    ("flow_core_flowversion", "submitted_by_id"): "''::character varying",
    ("flow_core_flowapproval", "approved_by_kind"): "''::character varying",
    ("flow_core_flowapproval", "approved_by_id"): "''::character varying",
    ("flow_core_flowsteprun", "checks"): "''::text",
    ("flow_core_flowsteprun", "build_id"): "''::character varying",
    ("flow_core_stepreceipt", "kind"): "'FORWARD'::character varying",
    ("flow_core_flowsignal", "runtime"): "'postgres'::character varying",
    ("flow_core_flowsignal", "scope"): "''::character varying",
    ("flow_core_stepreceipt", "build_id"): "''::character varying",
    ("flow_core_flowaudit", "transaction_id"): "0",
    ("flow_core_flowchangeevent", "transaction_id"): "0",
    ("flow_core_flowcontrolevent", "transaction_id"): "0",
}


@pytest.fixture
def run(make_flow, start):
    return start(make_flow(WAITING))


def _receipt(run, **values):
    return StepReceipt.objects.create(
        **{"run": run, "step_key": "ship", "state": ReceiptState.DONE, **values}
    )


def test_attempt_has_one_receipt_of_each_kind(run):
    for kind in StepKind:
        _receipt(run, kind=kind)

    for kind in StepKind:
        with pytest.raises(IntegrityError, match=CONSTRAINT), transaction.atomic():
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


def test_columns_have_their_defaults_in_the_database(db):
    """A row written by SQL, by a trigger or by code that leaves a column out gets these."""
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT table_name, column_name, column_default FROM information_schema.columns"
            " WHERE table_schema = current_schema() AND table_name LIKE 'flow_core_%%'"
            " AND column_default IS NOT NULL AND column_default NOT LIKE 'nextval%%'"
            " AND table_name NOT LIKE 'flow_core_flowaudit\\_%%'"
        )
        found = {(table, column): default for table, column, default in cursor.fetchall()}

    assert found == DEFAULTS
