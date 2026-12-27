"""Anchors show that audit rows were not changed, added or deleted afterwards (AD-27, ADR 0020)."""

import json
import os
import re
import subprocess
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from io import StringIO
from pathlib import Path

import psycopg
import pytest
from django.core.management import call_command
from django.core.management.base import CommandError
from django.db import connection, connections, transaction
from django.test.utils import CaptureQueriesContext, override_settings

from flow_common import clock
from flow_core.audit import anchors, partitions
from flow_core.audit import seal as audit
from flow_core.execution import service
from flow_core.models import (
    ApprovalBasis,
    AuditAnchor,
    FlowAudit,
    FlowChangeAction,
    FlowChangeEvent,
    FlowControlEvent,
    RunStatus,
)

from . import hooks
from .migrations_helper import tables_as_of

pytestmark = pytest.mark.django_db(transaction=True)

SIMPLE = {"start": "e", "steps": {"e": {"type": "end", "outcome": "ok"}}}
WAITING = {
    "start": "w",
    "steps": {
        "w": {"type": "await_signal", "signal": "go", "send_permission": "", "next": "e"},
        "e": {"type": "end", "outcome": "ok"},
    },
}
AUDIT = "rule_engine_flowaudit"
RECORDS = {
    "FlowAudit": (AUDIT, "finished_at", "run_id", "outcome"),
    "FlowChangeEvent": ("rule_engine_flowchangeevent", "created_at", "id", "reason"),
    "FlowControlEvent": ("rule_engine_flowcontrolevent", "created_at", "id", "reason"),
}
README = Path(__file__).parent.parent / "README.md"
NO_COPIES = "No copies were compared, so this does not show that nobody replaced the anchors."

STORED: list[dict] = []
BROKEN: list[int] = []


def store(anchor):
    """The hook of the host. It is broken for the anchors in ``BROKEN``."""
    if anchor["number"] in BROKEN:
        raise ConnectionError("password=hunter2")
    STORED.append(json.loads(json.dumps(anchor)))


@pytest.fixture(autouse=True)
def _store(settings):
    STORED.clear()
    BROKEN.clear()
    settings.RULE_ENGINE_AUDIT_ANCHOR_STORE = store


@pytest.fixture
def next_hour(monkeypatch):
    """Move the hour of the database on, without waiting."""
    state = {"hour": anchors.this_hour()}
    monkeypatch.setattr(anchors, "this_hour", lambda: state["hour"])

    def move(hours=1):
        state["hour"] += timedelta(hours=hours)
        return state["hour"]

    return move


@pytest.fixture
def real_months(transactional_db):
    """The partitions are afterwards as they were before."""

    def months():
        return dict(
            _sql(
                "SELECT c.relname, pg_get_expr(c.relpartbound, c.oid) FROM pg_inherits i"
                f" JOIN pg_class c ON c.oid = i.inhrelid WHERE i.inhparent = '{AUDIT}'::regclass"
            )
        )

    before = months()
    yield
    _sql(f"TRUNCATE {AUDIT}")
    after = months()
    for name in after.keys() - before.keys():
        _sql(f"DROP TABLE {name}")
    for name in before.keys() - after.keys():
        _sql(f"CREATE TABLE {name} PARTITION OF {AUDIT} {before[name]}")


@pytest.fixture
def write(db):
    """Save one row in one of the records, with a time given by the caller or now."""

    def go(record, at=None):
        at = at or clock.now()
        if record == "FlowAudit":
            return FlowAudit.objects.create(
                run_id=uuid.uuid4(),
                finished_at=at,
                started_at=at,
                flow_id=1,
                version_id=1,
                version_number=1,
                semantics_version=2,
                needs_attention=False,
                scope="acme",
                flow_slug="orders",
                version_hash=b"\x01",
                status=RunStatus.SUCCEEDED,
                outcome="ok",
                error_code="",
                failed_step="",
                trigger_kind="API",
                requested_by_kind="user",
                requested_by_id="7",
                trail=b"\x01\x00\x00\x00\x00\x00",
            )
        if record == "FlowChangeEvent":
            return FlowChangeEvent.objects.create(
                scope="acme",
                flow_id=1,
                flow_slug="orders",
                action=FlowChangeAction.CREATE,
                hash_after="1" * 64,
                actor_kind="user",
                actor_id="7",
                created_at=at,
            )
        event = FlowControlEvent.objects.create(
            run_id=uuid.uuid4(), action="CANCEL", status_before="WAITING"
        )
        assert at - event.created_at < timedelta(seconds=1)
        return event

    return go


@pytest.fixture
def anchored(write, next_hour):
    """Two rows in each record, covered by one anchor, and an empty anchor after it."""
    rows = {record: [write(record), write(record)] for record in RECORDS}
    _anchor()
    next_hour()
    _anchor()
    assert _verify() == (["Checked 6 row(s) and 2 anchor(s).", NO_COPIES], [])
    return rows


def _sql(statement, params=None):
    with connection.cursor() as cursor:
        cursor.execute(statement, params)
        return cursor.fetchall() if cursor.description else None


def _command(name, *args):
    """What the command wrote and, if it failed, its error message."""
    out, err = StringIO(), StringIO()
    error = None
    try:
        call_command(name, *args, stdout=out, stderr=err)
    except CommandError as failure:
        assert failure.returncode == 1
        error = str(failure)
    return out.getvalue().splitlines(), err.getvalue().splitlines(), error


def _anchor():
    out, err, error = _command("rule_engine_audit_anchor")
    assert (err, error) == ([], None)
    return out


def _verify(*args):
    """The problems, and what else it says. It must fail exactly when there are problems."""
    out, problems, error = _command("rule_engine_audit_verify", *args)
    if problems:
        assert error == f"The audit is not unchanged: {len(problems)} problem(s)."
    else:
        assert error is None
    return out, problems


def _covered(anchor):
    counts = {}
    for part in anchor.parts:
        counts[part["record"]] = counts.get(part["record"], 0) + part["count"]
    return counts


def _month(at):
    return f"{at.astimezone(UTC):%Y-%m}"


def _name(anchor):
    return f"anchor {anchor.number} of {anchor.hour.astimezone(UTC):%Y-%m-%d %H:%M} UTC"


def _copies(tmp_path, copies):
    path = tmp_path / "copies.jsonl"
    path.write_text("".join(json.dumps(copy) + "\n" for copy in copies))
    return f"--copies={path}"


def _in_thread(pool, function, *args):
    def call():
        try:
            return function(*args)
        finally:
            connections.close_all()

    return pool.submit(call)


# ------------------------------------------------------------------------------- making anchors


def test_covers_every_new_row_of_all_records_and_is_stored_once(make_flow, start, settle):
    """Rows as the engine writes them."""
    run = start(make_flow(WAITING))
    settle()
    service.cancel_run(run.scope, run.pk, principal=hooks.OPERATOR, reason="")
    settle()
    expected = {
        "FlowAudit": FlowAudit.objects.count(),
        "FlowChangeEvent": FlowChangeEvent.objects.count(),
        "FlowControlEvent": FlowControlEvent.objects.count(),
    }
    assert expected == {"FlowAudit": 1, "FlowChangeEvent": 4, "FlowControlEvent": 1}

    out = _anchor()

    anchor = AuditAnchor.objects.get()
    assert out == ["Made anchor 1 for 6 row(s).", "Handed over anchor 1."]
    assert _covered(anchor) == expected
    assert (anchor.number, anchor.previous_root, anchor.format) == (1, "", 1)
    assert STORED == [
        {
            "number": 1,
            "hour": anchor.hour.isoformat(timespec="microseconds"),
            "format": 1,
            "snapshot": anchor.snapshot,
            "parts": anchor.parts,
            "previous_root": "",
            "root": anchor.root,
        }
    ]
    assert _anchor() == ["This hour has an anchor already."]
    assert len(STORED) == 1
    assert _verify() == (["Checked 6 row(s) and 1 anchor(s).", NO_COPIES], [])


def test_next_anchor_covers_only_what_is_new(write, next_hour):
    write("FlowAudit")
    _anchor()
    write("FlowChangeEvent")
    next_hour()
    _anchor()

    first, second = AuditAnchor.objects.order_by("number")
    assert (_covered(first), _covered(second)) == ({"FlowAudit": 1}, {"FlowChangeEvent": 1})
    assert second.previous_root == first.root


def test_hour_without_rows_has_an_anchor(anchored):
    empty = AuditAnchor.objects.get(number=2)

    assert (empty.parts, len(STORED)) == ([], 2)


def test_missed_hours_are_covered_by_the_next_anchor(write, next_hour):
    write("FlowAudit")
    _anchor()
    write("FlowAudit")
    hour = next_hour(5)

    _anchor()

    newest = AuditAnchor.objects.get(number=2)
    assert (newest.hour, _covered(newest)) == (hour, {"FlowAudit": 1})
    assert _verify()[1] == []


def test_failed_hook_gets_the_missed_anchors_later_and_in_order(write, next_hour):
    write("FlowAudit")
    BROKEN.append(1)
    message = (
        "RULE_ENGINE_AUDIT_ANCHOR_STORE failed for anchor 1 with ConnectionError. "
        "The next run tries again."
    )

    assert _command("rule_engine_audit_anchor") == (
        ["Made anchor 1 for 1 row(s)."],
        [],
        message,
    )
    next_hour()
    assert _command("rule_engine_audit_anchor")[2] == message
    assert (STORED, AuditAnchor.objects.filter(handed_over_at=None).count()) == ([], 2)

    BROKEN.clear()
    out = _anchor()

    assert out == [
        "This hour has an anchor already.",
        "Handed over anchor 1.",
        "Handed over anchor 2.",
    ]
    assert [copy["number"] for copy in STORED] == [1, 2]


def test_failed_command_exits_with_1(write):
    """As cron sees it."""
    result = _process("rule_engine_audit_verify").communicate(timeout=60)

    assert result == (
        f"Checked 0 row(s) and 0 anchor(s).\n{NO_COPIES}\n",
        "There is no anchor to compare the audit with.\n"
        "CommandError: The audit is not unchanged: 1 problem(s).\n",
    )


def test_anchors_without_a_hook_wait_for_one(write):
    write("FlowAudit")
    with override_settings(RULE_ENGINE_AUDIT_ANCHOR_STORE=None):
        result = _command("rule_engine_audit_anchor")

    assert result == (
        ["Made anchor 1 for 1 row(s)."],
        ["RULE_ENGINE_AUDIT_ANCHOR_STORE is not set, so the anchors have no copy."],
        None,
    )
    assert _anchor()[-1] == "Handed over anchor 1."


def _process(command):
    return subprocess.Popen(
        [sys.executable, "-m", "django", command],
        env={
            **os.environ,
            "DJANGO_SETTINGS_MODULE": "tests.settings",
            "RULE_ENGINE_TEST_DB_NAME": connection.settings_dict["NAME"],
        },
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def test_two_processes_at_once_make_one_anchor(write, next_hour):
    write("FlowAudit")
    with ThreadPoolExecutor(max_workers=6) as pool:
        futures = [_in_thread(pool, _command, "rule_engine_audit_anchor") for _ in range(6)]
        results = [future.result() for future in futures]

    assert [(err, error) for _, err, error in results] == [([], None)] * 6
    lines = [line for out, _, _ in results for line in out]
    assert lines.count("Made anchor 1 for 1 row(s).") == 1
    assert lines.count("This hour has an anchor already.") == 5
    assert AuditAnchor.objects.get().number == 1
    assert [copy["number"] for copy in STORED] == [1]


def test_waits_for_another_process_only_for_a_while(write, monkeypatch):
    monkeypatch.setattr(anchors, "LOCK_TIMEOUT", "100ms")
    with ThreadPoolExecutor(max_workers=1) as pool, anchors._one_at_a_time(anchors._MAKE_LOCK):
        _, _, error = _in_thread(pool, _command, "rule_engine_audit_anchor").result(timeout=20)

    assert error == "Gave up, run it again later: canceling statement due to lock timeout"
    assert AuditAnchor.objects.exists() is False


def test_hook_that_hangs_does_not_stop_the_next_anchor(write, next_hour, settings):
    """It belongs to another process, which holds up only what is handed over."""
    entered, leave = threading.Event(), threading.Event()

    def hang(anchor):
        entered.set()
        assert leave.wait(timeout=20)

    settings.RULE_ENGINE_AUDIT_ANCHOR_STORE = hang
    with ThreadPoolExecutor(max_workers=1) as pool:
        first = _in_thread(pool, _command, "rule_engine_audit_anchor")
        assert entered.wait(timeout=20)
        next_hour()
        try:
            second = anchors.make()
        finally:
            leave.set()
        assert first.result(timeout=20)[2] is None

    assert second.number == 2


def test_refuses_a_database_that_counts_transactions_from_the_start(anchored, next_hour):
    AuditAnchor.objects.filter(number=2).update(snapshot=f"{2**60}:{2**60}:")
    next_hour()

    _, _, error = _command("rule_engine_audit_anchor")

    assert error.startswith("The transaction numbers of this database are lower than")
    assert AuditAnchor.objects.count() == 2


# ------------------------------------------------------------------------------- open transactions


@pytest.mark.parametrize("wrote_before", [True, False])
@pytest.mark.parametrize("record", RECORDS)
def test_transaction_open_during_the_anchor_is_covered_by_the_next(
    write, next_hour, record, wrote_before
):
    """Postgres numbers a transaction at its first write, so both kinds must work."""
    began, go_on = threading.Event(), threading.Event()

    def slow():
        with transaction.atomic():
            _sql("SELECT now()")
            at = clock.now()
            if wrote_before:
                write("FlowChangeEvent" if record != "FlowChangeEvent" else "FlowAudit")
            began.set()
            assert go_on.wait(30)
            return write(record, None if record == "FlowControlEvent" else at).pk

    with ThreadPoolExecutor(max_workers=1) as pool:
        saving = _in_thread(pool, slow)
        assert began.wait(30)
        write(record)  # a later transaction that ends first
        _anchor()
        go_on.set()
        saving.result()
    first = AuditAnchor.objects.get()
    assert _covered(first) == {record: 1}
    assert _verify()[1] == []

    next_hour()
    _anchor()

    second = AuditAnchor.objects.get(number=2)
    assert _covered(second)[record] == 1
    assert sum(_covered(second).values()) == 1 + wrote_before
    assert _verify()[1] == []


def test_transaction_older_than_the_allowed_clock_difference_is_no_false_alarm(
    write, next_hour, settings
):
    """The begin of the transaction counts, not how long ago the row's time is."""
    settings.RULE_ENGINE_AUDIT_CLOCK_SKEW_SECONDS = 0
    began, go_on = threading.Event(), threading.Event()

    def slow():
        with transaction.atomic():
            _sql("SELECT now()")
            at = clock.now()
            began.set()
            assert go_on.wait(30)
            write("FlowAudit", at)

    with ThreadPoolExecutor(max_workers=1) as pool:
        saving = _in_thread(pool, slow)
        assert began.wait(30)
        _anchor()
        time.sleep(0.2)
        go_on.set()
        saving.result()
    next_hour()
    _anchor()

    assert _covered(AuditAnchor.objects.get(number=2)) == {"FlowAudit": 1}
    assert _verify()[1] == []


# ------------------------------------------------------------------------------- tampering


@pytest.mark.parametrize("record", RECORDS)
def test_changed_row_is_detected(anchored, record):
    table, _, key, column = RECORDS[record]
    row = anchored[record][0]

    _sql(f"UPDATE {table} SET {column} = 'x' WHERE {key} = %s", [row.pk])

    first = AuditAnchor.objects.get(number=1)
    month = first.parts[0]["month"]
    assert _verify()[1] == [
        f"{record} of {month}, {_name(first)}: the 2 row(s) are not the same as then."
    ]


@pytest.mark.parametrize("record", RECORDS)
def test_deleted_row_is_detected(anchored, record):
    table, _, key, _ = RECORDS[record]
    row = anchored[record][0]

    _sql(f"DELETE FROM {table} WHERE {key} = %s", [row.pk])

    first = AuditAnchor.objects.get(number=1)
    month = first.parts[0]["month"]
    assert _verify()[1] == [f"{record} of {month}, {_name(first)}: 2 row(s) then, 1 now."]


def _insert_copy(record, row, *, hours, extra=""):
    """What somebody with SQL would do: copy a row, with another id and an older time."""
    table, time_column, key, _ = RECORDS[record]
    columns = [
        name
        for (name,) in _sql(
            "SELECT attname FROM pg_attribute WHERE attrelid = %s::regclass AND attnum > 0", [table]
        )
    ]
    new = (
        "gen_random_uuid()"
        if key == "run_id"
        else f"nextval(pg_get_serial_sequence('{table}', 'id'))"
    )
    values = {
        **{name: name for name in columns},
        key: new,
        time_column: f"{time_column} - interval '{hours} hours'",
    }
    if extra:
        values["transaction_started_at"] = extra
    ((pk,),) = _sql(
        f"INSERT INTO {table} ({', '.join(values)}) SELECT {', '.join(values.values())}"
        f" FROM {table} WHERE {key} = %s RETURNING {key}",
        [row.pk],
    )
    return pk


@pytest.mark.parametrize("then_anchored", [True, False])
@pytest.mark.parametrize(
    ("_case", "extra"), [("copied", ""), ("claims_an_old_transaction", "'2020-01-01Z'")]
)
@pytest.mark.parametrize("record", RECORDS)
def test_row_inserted_with_an_old_time_is_detected(
    anchored, next_hour, record, _case, extra, then_anchored
):
    pk = _insert_copy(record, anchored[record][0], hours=3, extra=extra)
    if then_anchored:
        next_hour()
        _anchor()

    (problem,) = _verify()[1]

    assert problem.startswith(f"{record} {pk} has the time ")
    assert ", but was only saved in a transaction that began at " in problem


def test_many_rows_with_an_old_time_are_counted(anchored):
    for _ in range(7):
        _insert_copy("FlowAudit", anchored["FlowAudit"][0], hours=3)

    problems = _verify()[1]

    assert len(problems) == anchors.MAX_NAMED + 1
    assert problems[-1] == "FlowAudit: 2 more row(s) like the last one."


def test_row_inserted_past_the_trigger_is_detected(anchored):
    """Whoever owns the table can switch the trigger off and pretend that the row is old."""
    _sql(f"ALTER TABLE {AUDIT} DISABLE TRIGGER rule_engine_note_transaction")
    try:
        _insert_copy("FlowAudit", anchored["FlowAudit"][0], hours=3)
    finally:
        _sql(f"ALTER TABLE {AUDIT} ENABLE TRIGGER rule_engine_note_transaction")

    first = AuditAnchor.objects.get(number=1)
    problems = _verify()[1]

    assert [line for line in problems if _name(first) in line] != []


@pytest.mark.parametrize("record", RECORDS)
@pytest.mark.parametrize(
    ("_case", "began", "problem"),
    [
        ("no_begin", "NULL", "{record} {pk} does not say when its transaction began."),
        ("begin", "now()", None),
    ],
)
def test_row_that_no_anchor_would_ever_cover_is_detected(
    anchored, next_hour, record, _case, began, problem
):
    table, _, key, _ = RECORDS[record]
    pk = anchored[record][0].pk
    _sql(f"ALTER TABLE {table} DISABLE TRIGGER rule_engine_note_transaction")
    try:
        added = _insert_copy(record, anchored[record][0], hours=0)
        _sql(
            f"UPDATE {table} SET transaction_id = {2**60}, transaction_started_at = {began}"
            f" WHERE {key} = %s",
            [added],
        )
    finally:
        _sql(f"ALTER TABLE {table} ENABLE TRIGGER rule_engine_note_transaction")
    assert added != pk
    next_hour()
    _anchor()

    expected = [problem.format(record=record, pk=added)] if problem else []
    assert _verify()[1] == [
        *expected,
        f"{record}: 1 row(s) of a transaction that has not begun yet.",
    ]


def test_changed_anchor_is_detected(anchored):
    AuditAnchor.objects.filter(number=2).update(snapshot="1:1:")

    second = AuditAnchor.objects.get(number=2)
    assert f"{_name(second)} was changed." in _verify()[1]


def test_missing_anchor_is_detected(anchored, next_hour):
    next_hour()
    _anchor()
    AuditAnchor.objects.filter(number=2).delete()

    third = AuditAnchor.objects.get(number=3)
    assert _verify()[1] == [f"The anchor before {_name(third)} is missing."]


def _rebuild_anchors():
    """As good as somebody with all rights and this code can do it."""
    previous = None
    for anchor in AuditAnchor.objects.order_by("number"):
        after = anchors.Snapshot.parse(previous.snapshot) if previous else None
        until = anchors.Snapshot.parse(anchor.snapshot)
        anchor.parts = anchors._read(anchors.FORMATS[1], after, until).parts()
        anchor.previous_root = previous.root if previous else ""
        anchor.root = anchors._root(anchor)
        anchor.save()
        previous = anchor


def test_rebuilt_anchors_differ_from_the_copies(anchored, tmp_path):
    copies = _copies(tmp_path, STORED)
    assert _verify(copies) == (
        ["Checked 6 row(s) and 2 anchor(s).", "Compared 2 copies, the newest of anchor 2."],
        [],
    )

    FlowAudit.objects.filter(pk=anchored["FlowAudit"][0].pk).update(outcome="x")
    _rebuild_anchors()

    assert _verify()[1] == []  # nothing in the database gives it away
    first, second = AuditAnchor.objects.order_by("number")
    assert _verify(copies)[1] == [
        f"{_name(first)} is not the same as its copy.",
        f"{_name(second)} is not the same as its copy.",
    ]
    # The newest copy vouches for all before it.
    assert _verify(_copies(tmp_path, STORED[-1:]))[1] == [
        f"{_name(second)} is not the same as its copy."
    ]


def test_rebuilt_anchor_breaks_the_chain(anchored):
    """Whoever replaces an anchor must replace all after it, up to the newest copy."""
    FlowAudit.objects.filter(pk=anchored["FlowAudit"][0].pk).update(outcome="x")
    second = AuditAnchor.objects.get(number=2)
    _rebuild_anchors()
    second.save()

    assert _verify()[1] == [f"{_name(second)} does not follow from the anchor before it."]


def test_anchor_that_was_made_anew_has_two_copies(anchored, tmp_path, next_hour):
    """The command hands over the new anchors too, and the store may keep both."""
    FlowAudit.objects.filter(pk=anchored["FlowAudit"][0].pk).update(outcome="x")
    AuditAnchor.objects.all().delete()
    _anchor()

    first = AuditAnchor.objects.get()
    assert [copy["number"] for copy in STORED] == [1, 2, 1]
    problems = [
        "Anchor 1 has 2 different copies.",
        f"Anchor 2 of {STORED[1]['hour']} is gone.",
    ]
    assert _verify(_copies(tmp_path, STORED))[1] == problems
    assert _verify(_copies(tmp_path, STORED[::-1]))[1] == problems
    assert _verify(_copies(tmp_path, STORED[:1]))[1] == [
        f"{_name(first)} is not the same as its copy."
    ]


def test_same_copy_twice_is_no_problem(anchored, tmp_path):
    assert _verify(_copies(tmp_path, [*STORED, *STORED]))[1] == []


def test_chain_is_followed_to_the_newest_copy(write, next_hour, tmp_path):
    """Also if only the first day is checked. That it does not lead there gives the change away."""
    row = write("FlowAudit")
    for _ in range(4):
        _anchor()
        next_hour(24)
    first, second, third, _ = AuditAnchor.objects.order_by("number")
    day = f"--until={first.hour.astimezone(UTC).date()}"
    newest = _copies(tmp_path, STORED[2:3])
    assert _verify(day, newest)[1] == []

    FlowAudit.objects.filter(pk=row.pk).update(outcome="x")
    _rebuild_anchors()
    third.save()

    assert _verify(day)[1] == []
    assert _verify(day, newest)[1] == [f"{_name(third)} does not follow from the anchor before it."]


def test_newest_anchor_that_was_deleted_is_missed_by_its_copy(anchored, tmp_path):
    AuditAnchor.objects.filter(number=2).delete()

    assert _verify(_copies(tmp_path, STORED))[1] == [f"Anchor 2 of {STORED[1]['hour']} is gone."]


@pytest.mark.parametrize("text", ["", "no json\n", "[1]\n", '{"number": 1}\n'])
def test_refuses_copies_that_are_none(anchored, tmp_path, text):
    path = tmp_path / "copies.jsonl"
    path.write_text(text)

    result = _command("rule_engine_audit_verify", f"--copies={path}")

    assert result == ([], [], "--copies must have one anchor as a JSON object on each line.")


def test_can_be_limited_to_a_period(write, next_hour):
    rows = []
    for _ in range(3):
        rows.append(write("FlowAudit"))
        _anchor()
        next_hour(24)
    days = [anchor.hour.astimezone(UTC).date() for anchor in AuditAnchor.objects.order_by("number")]
    FlowAudit.objects.filter(pk=rows[1].pk).update(outcome="x")

    def problems(*args):
        out, found = _verify(*args)
        return out[0], len(found)

    assert problems() == ("Checked 3 row(s) and 3 anchor(s).", 1)
    assert problems(f"--since={days[2]}") == ("Checked 1 row(s) and 1 anchor(s).", 0)
    assert problems(f"--until={days[0]}") == ("Checked 1 row(s) and 1 anchor(s).", 0)
    assert problems(f"--since={days[1]}", f"--until={days[1]}") == (
        "Checked 1 row(s) and 1 anchor(s).",
        1,
    )
    assert problems(f"--since={days[2] + timedelta(days=9)}") == (
        "Checked 0 row(s) and 0 anchor(s).",
        1,
    )


# ------------------------------------------------------------------------------- dropped months


@pytest.fixture
def months_later(anchored, real_months, monkeypatch):
    """The rows of ``anchored`` are now this many months old."""
    month = partitions.month_of(anchored["FlowAudit"][0].finished_at)

    def go(months):
        later = month + months
        now = datetime(later // 12, later % 12 + 1, 15, tzinfo=UTC)
        monkeypatch.setattr(clock, "now", lambda: now)
        return partitions.partition_name(month)

    return go


def test_dropped_month_past_retention_is_no_false_alarm(months_later):
    name = months_later(14)
    out, _, error = _command("rule_engine_audit_partitions", "--drop-expired")
    assert (out[-1], error) == (f"Dropped {name}.", None)
    assert FlowAudit.objects.exists() is False

    out, problems = _verify()

    assert (out[0], problems) == ("Checked 4 row(s) and 2 anchor(s).", [])


def test_rows_that_moved_to_their_month_are_no_false_alarm(write, real_months):
    """They were anchored in the default partition, because their month did not exist yet."""

    def places():
        return _sql(f"SELECT DISTINCT tableoid::regclass::text FROM {AUDIT}")

    now = clock.now()
    month = partitions.month_of(now)
    name = partitions.partition_name(month)
    _sql(f"DROP TABLE {name}")
    for _ in range(2):
        write("FlowAudit", at=now)
    _anchor()
    assert places() == [(f"{AUDIT}_default",)]

    assert partitions.create(month) == 2

    assert places() == [(name,)]
    assert _verify()[1] == []


@pytest.mark.parametrize(
    ("_case", "months", "statement"),
    [
        ("dropped_too_early", 13, "DROP TABLE {}"),
        ("expired_but_only_emptied", 14, "DELETE FROM {}"),
    ],
)
def test_other_ways_to_lose_a_month_are_detected(months_later, _case, months, statement):
    _sql(statement.format(months_later(months)))

    first = AuditAnchor.objects.get(number=1)
    (problem,) = _verify()[1]
    assert problem.endswith(f"{_name(first)}: 2 row(s) then, 0 now.")


# ------------------------------------------------------------------------------- what is hashed


def test_every_column_is_hashed():
    """A new column needs a new format, or changing it would go unnoticed."""
    for record in anchors.FORMATS[anchors.NEWEST_FORMAT]:
        columns = {field.attname for field in record.model._meta.concrete_fields}
        assert set(record.columns) == columns
        assert len(record.columns) == len(columns)


def test_hash_never_changes():
    """Written down here, so a new Python or a change to the code cannot make old anchors wrong."""
    at = datetime.fromisoformat("2026-12-26T15:04:05+07:00")
    row = (uuid.UUID(int=1), at, None, True, 7, 'é"\n', b"\x00\xff")
    content = anchors.Content()
    content.add("FlowAudit", at, row)
    content.add("FlowAudit", at, row)
    line = (
        '["00000000000000000000000000000001","2026-12-26T08:04:05.000000+00:00",null,true,7,'
        '"\\u00e9\\"\\n","00ff"]\n'
    )
    assert anchors._encode(row).decode() + "\n" == line
    assert content.parts() == [
        {
            "record": "FlowAudit",
            "month": "2026-12",
            "count": 2,
            "hash": "dee3cbe6601a0611a079ca43ef2c7dd54557e34a7a5edbbf7ae4b21526fb1fe7",
        }
    ]


def test_reads_the_rows_in_batches(write, monkeypatch):
    monkeypatch.setattr(anchors, "BATCH", 2)
    for _ in range(5):
        write("FlowChangeEvent")
    with CaptureQueriesContext(connection) as queries:
        _anchor()

    assert _covered(AuditAnchor.objects.get()) == {"FlowChangeEvent": 5}
    reads = [q["sql"] for q in queries if 'FROM "rule_engine_flowchangeevent"' in q["sql"]]
    assert len(reads) == 1
    assert "DECLARE" in reads[0]


# ------------------------------------------------------------------------------- migrations


def test_rows_from_before_the_upgrade_are_covered_and_not_rewritten(write):
    """A worker of the previous release does not name the new columns."""
    with tables_as_of("0018_release_key"):
        _sql(
            "INSERT INTO rule_engine_flowchangeevent (scope, flow_id, flow_slug, action,"
            " hash_before, hash_after, actor_kind, actor_id, reason, created_at) VALUES"
            " ('acme', 1, 'orders', 'CREATE', '', '', 'user', '7', '', now() - interval '2 days')"
        )
    old = FlowChangeEvent.objects.get()
    assert (old.transaction_id, old.transaction_started_at) == (0, None)
    _sql(
        "INSERT INTO rule_engine_flowchangeevent (scope, flow_id, flow_slug, action,"
        " hash_before, hash_after, actor_kind, actor_id, reason, created_at) VALUES"
        " ('acme', 1, 'orders', 'EDIT', '', '', 'user', '7', '', now())"
    )

    _anchor()

    assert _covered(AuditAnchor.objects.get()) == {"FlowChangeEvent": 2}
    assert _verify()[1] == []


def test_every_partition_has_a_valid_index(db):
    parts = "SELECT count(*) FROM pg_inherits WHERE inhparent = %s::regclass"
    assert _sql(parts, ["flowaudit_transaction"]) == _sql(parts, [AUDIT])
    assert _sql(
        "SELECT bool_and(indisvalid) FROM pg_index WHERE indexrelid::regclass::text LIKE"
        " '%%\\_transaction'"
    ) == [(True,)]


# ------------------------------------------------------------------------------- database rights


@pytest.fixture
def grants():
    """The SQL of the README, for a role that exists only during the test. Before it the role has
    all rights, now and on new tables, as many databases are set up."""
    (sql,) = re.findall(r"```sql\n(-- Rights on the audit.*?)```", README.read_text(), re.S)
    assert "rule_engine_app" in sql
    role = f"rule_engine_app_{uuid.uuid4().hex[:12]}"
    _sql(f"CREATE ROLE {role} LOGIN PASSWORD 'test'")
    try:
        _sql(f"GRANT ALL ON ALL TABLES IN SCHEMA public TO {role}")
        _sql(f"GRANT ALL ON ALL SEQUENCES IN SCHEMA public TO {role}")
        _sql(f"ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO {role}")
        yield role, sql.replace("rule_engine_app", role)
    finally:
        _sql(f"DROP OWNED BY {role}")
        _sql(f"DROP ROLE {role}")


def _connect_as(role):
    settings = connection.settings_dict
    return psycopg.connect(
        host=settings["HOST"],
        port=settings["PORT"],
        dbname=settings["NAME"],
        user=role,
        password="test",
        autocommit=True,
    )


def test_role_with_the_grants_of_the_readme_can_only_add_and_read(
    real_months, write, grants, monkeypatch
):
    role, sql = grants
    write("FlowAudit")
    _sql(sql)
    # A partition that is created after the grants.
    month = partitions.month_of(clock.now()) + partitions.MONTHS_AHEAD + 1
    assert partitions.create(month) == 0
    tables = [table for table, *_ in RECORDS.values()]
    tables += [
        name
        for (name,) in _sql(
            "SELECT inhrelid::regclass::text FROM pg_inherits WHERE inhparent = %s::regclass",
            [AUDIT],
        )
    ]
    assert partitions.partition_name(month) in tables
    assert f"{AUDIT}_default" in tables

    with _connect_as(role) as app:
        for table in [*tables, "rule_engine_auditanchor"]:
            for statement in (
                f"UPDATE {table} SET {_a_column(table)} = {_a_column(table)}",
                f"DELETE FROM {table}",
                f"TRUNCATE {table}",
                f"ALTER TABLE {table} DISABLE TRIGGER ALL",
            ):
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    app.execute(statement)
        for table in [*(table for table, *_ in RECORDS.values()), "rule_engine_auditanchor"]:
            app.execute(f"SELECT * FROM {table}")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            app.execute("INSERT INTO rule_engine_auditanchor DEFAULT VALUES")


def _a_column(table):
    return {"rule_engine_auditanchor": "root"}.get(
        table, "outcome" if table.startswith(AUDIT) else "reason"
    )


def test_engine_works_with_the_grants_of_the_readme(make_flow, start, settle, grants, next_hour):
    role, sql = grants
    _sql(sql)
    _sql(f"SET ROLE {role}")
    try:
        run = start(make_flow(WAITING))
        settle()
        service.cancel_run(run.scope, run.pk, principal=hooks.OPERATOR, reason="")
        settle()
    finally:
        _sql("RESET ROLE")

    assert FlowAudit.objects.get().run_id == run.pk
    _anchor()
    _sql(f"SET ROLE {role}")
    try:
        assert _verify()[1] == []
    finally:
        _sql("RESET ROLE")


# ------------------------------------------------------------------------------- GET audit/changes/


def _get(client, token="auditor", **query):
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    return client.get("/flows/audit/changes/", query, headers=headers)


@pytest.fixture
def two_flows(db, approval_off):
    """A flow with a published version and one with only settings, both changed by the author."""
    order = service.create_flow("acme", "order", principal=hooks.STAFF)
    draft = service.save_draft(order, SIMPLE, {}, principal=hooks.STAFF)
    service.publish_version(draft, principal=hooks.STAFF)
    service.create_flow("acme", "invoice", principal=hooks.STAFF)
    return order


def test_lists_the_changes_of_one_flow(client, two_flows):
    response = _get(client, flow="order")

    assert response.status_code == 200
    events = FlowChangeEvent.objects.filter(flow_slug="order").order_by("-pk")
    assert [event.action for event in events] == ["PUBLISH", "EDIT", "CREATE"]
    assert response.json() == {
        "changes": [
            {
                "id": event.pk,
                "flow": "order",
                "version": event.version_number,
                "action": event.action,
                "hash_before": event.hash_before,
                "hash_after": event.hash_after,
                "actor": {"kind": hooks.STAFF.kind, "id": hooks.STAFF.id},
                "reason": ApprovalBasis.APPROVAL_OFF.label if event.action == "PUBLISH" else "",
                "created_at": event.created_at.isoformat(),
            }
            for event in events
        ],
        "next_before": None,
    }


def test_lists_the_changes_of_all_flows_without_a_name(client, two_flows):
    changes = _get(client).json()["changes"]

    assert [change["flow"] for change in changes] == ["invoice", "order", "order", "order"]


FORBIDDEN = {"error": {"code": "FORBIDDEN", "message": "Permission denied."}}


@pytest.mark.parametrize(
    ("_case", "token", "scope_resolver", "status", "body"),
    [
        (
            "nobody",
            None,
            "acme_scope",
            401,
            {"error": {"code": "UNAUTHENTICATED", "message": "Unauthenticated."}},
        ),
        ("viewer", "viewer", "acme_scope", 403, FORBIDDEN),
        ("author", "staff", "acme_scope", 403, FORBIDDEN),
        ("operator", "operator", "acme_scope", 403, FORBIDDEN),
        ("approver", "approver", "acme_scope", 403, FORBIDDEN),
        ("auditor", "auditor", "acme_scope", 200, None),
        (
            "auditor_of_another_scope",
            "auditor",
            "other_scope",
            200,
            {"changes": [], "next_before": None},
        ),
    ],
)
def test_authorization(client, two_flows, _case, token, scope_resolver, status, body):
    with override_settings(RULE_ENGINE_SCOPE_RESOLVER=f"tests.hooks.{scope_resolver}"):
        response = _get(client, token, flow="order")

    assert response.status_code == status
    if body is None:
        actions = [change["action"] for change in response.json()["changes"]]
        assert actions == ["PUBLISH", "EDIT", "CREATE"]
    else:
        assert response.json() == body


def test_pages_neither_skip_nor_repeat_events_of_the_same_moment(client, write, monkeypatch):
    monkeypatch.setattr(audit, "CHANGE_LIST_LIMIT", 3)
    at = clock.now()
    # The clock of one process is behind, so the times do not follow the order.
    expected = [
        write("FlowChangeEvent", at - timedelta(seconds=late)).pk for late in (0, 0, 9, 0, 0, 0, 0)
    ]

    found, pages, before = [], 0, None
    while pages == 0 or before:
        with CaptureQueriesContext(connection) as queries:
            page = _get(client, flow="orders", **({"before": before} if before else {})).json()
        assert len(queries) == 1
        found += [change["id"] for change in page["changes"]]
        before = page["next_before"]
        pages += 1
        if pages == 1:
            write("FlowChangeEvent")  # one that comes in between
    assert (found, pages) == (expected[::-1], 3)


@pytest.mark.parametrize("before", ["x", "-1", "1.5", "9" * 19, "1,2"])
def test_refuses_a_wrong_cursor(client, two_flows, before):
    response = _get(client, before=before)

    assert response.status_code == 400
    assert response.json() == {
        "error": {
            "code": "INVALID_INPUT",
            "message": "Invalid input.",
            "errors": [{"field": "before", "message": "Not a next_before of this list."}],
        }
    }
