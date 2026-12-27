"""The audit table gets a partition for each month, and loses only whole months past retention.

Dropping cannot be undone, so most of these tests are about what stays."""

import os
import subprocess
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from io import StringIO

import pytest
from django.core.management import call_command
from django.core.management.base import CommandError
from django.db import connection, connections, transaction
from django.test.utils import CaptureQueriesContext, override_settings

from flow_common import clock
from flow_core.audit import partitions
from flow_core.audit import seal as audit
from flow_core.models import FlowAudit, FlowRun, RunStatus
from flow_legacy import runner

COMMAND = "rule_engine_audit_partitions"
TABLE = "rule_engine_flowaudit"
DEFAULT = f"{TABLE}_default"
SIMPLE = {"start": "e", "steps": {"e": {"type": "end", "outcome": "ok"}}}
NOW = "2031-06-15T12:00:00+00:00"
WINDOW = {f"{TABLE}_2031_{month:02}" for month in (6, 7, 8, 9)}


def _sql(statement, params=None):
    with connection.cursor() as cursor:
        cursor.execute(statement, params)
        return cursor.fetchall() if cursor.description else None


def _bounds():
    """Every partition with its bounds, as Postgres has them."""
    return dict(
        _sql(
            "SELECT c.oid::regclass::text, pg_get_expr(c.relpartbound, c.oid) FROM pg_inherits i"
            " JOIN pg_class c ON c.oid = i.inhrelid WHERE i.inhparent = %s::regclass",
            [TABLE],
        )
    )


def _months():
    return set(_bounds()) - {DEFAULT}


def _range(begin, end):
    return f"FOR VALUES FROM ('{begin} 00:00:00+00') TO ('{end} 00:00:00+00')"


def _add_partition(name, begin, end, *, extra=""):
    _sql(f"CREATE TABLE {name} PARTITION OF {TABLE} {_range(begin, end)} {extra}")


def _rows(name=TABLE):
    return sorted(_sql(f"SELECT * FROM {name}"))


def _run(*args):
    out, err = StringIO(), StringIO()
    call_command(COMMAND, *args, stdout=out, stderr=err)
    return out.getvalue().splitlines(), err.getvalue().splitlines()


def _in_thread(pool, function, *args):
    def call():
        try:
            return function(*args)
        finally:
            connections.close_all()

    return pool.submit(call)


def _wait_until(condition):
    deadline = time.monotonic() + 20
    while not condition():
        assert time.monotonic() < deadline, "It did not happen in 20 seconds."
        time.sleep(0.01)


def _is_someone_waiting_for_the_table():
    waiting = "SELECT EXISTS(SELECT 1 FROM pg_locks WHERE relation = %s::regclass AND NOT granted)"
    return _sql(waiting, [TABLE])[0][0]


@pytest.fixture
def today(monkeypatch):
    def set_clock(text):
        monkeypatch.setattr(clock, "now", lambda: datetime.fromisoformat(text))

    return set_clock


@pytest.fixture
def no_months(db, today):
    """Only the default partition, on 15 June 2031."""
    for name in _months():
        _sql(f"DROP TABLE {name}")
    today(NOW)


@pytest.fixture
def ended(db):
    """Write the record of a run that ended at that time."""

    def write(text):
        at = datetime.fromisoformat(text)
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

    return write


@pytest.fixture
def three_old_months(no_months, ended):
    """1, 13 and 14 months ago, each with rows on its first and its last day."""
    names = []
    for begin, last, end in (
        ("2031-05-01", "2031-05-31", "2031-06-01"),
        ("2030-05-01", "2030-05-31", "2030-06-01"),
        ("2030-04-01", "2030-04-30", "2030-05-01"),
    ):
        name = f"{TABLE}_{begin[:4]}_{begin[5:7]}"
        _add_partition(name, begin, end)
        ended(f"{begin}T00:00:00+00:00")
        ended(f"{last}T23:59:59.999999+00:00")
        names.append(name)
    return names


@pytest.fixture
def real_months(transactional_db):
    """For tests that commit: the partitions are afterwards as they were before."""
    before = _bounds()
    yield
    _sql(f"TRUNCATE {TABLE}")  # rows in the default partition would be in the way
    for name in set(_bounds()) - set(before):
        _sql(f"DROP TABLE {name}")
    for name in set(before) - set(_bounds()):
        _sql(f"CREATE TABLE {name} PARTITION OF {TABLE} {before[name]}")


# ------------------------------------------------------------------------------- creating


def test_creates_this_month_and_the_next_three(no_months):
    out, err = _run()

    assert _bounds() == {
        DEFAULT: "DEFAULT",
        f"{TABLE}_2031_06": _range("2031-06-01", "2031-07-01"),
        f"{TABLE}_2031_07": _range("2031-07-01", "2031-08-01"),
        f"{TABLE}_2031_08": _range("2031-08-01", "2031-09-01"),
        f"{TABLE}_2031_09": _range("2031-09-01", "2031-10-01"),
    }
    assert out == [
        *(f"Created {name}." for name in sorted(WINDOW)),
        "No partition is past the retention of 13 months.",
    ]
    assert err == []


def test_second_run_changes_and_locks_nothing(no_months):
    _run()
    before = _bounds()

    with CaptureQueriesContext(connection) as queries:
        out, err = _run()

    assert _bounds() == before
    assert (out, err) == (["No partition is past the retention of 13 months."], [])
    assert [query["sql"] for query in queries if "LOCK TABLE" in query["sql"]] == []


@pytest.mark.parametrize(
    ("_case", "now", "months"),
    [
        ("last_day_of_the_year", "2030-12-31T23:59:59+00:00", ("12-01", "01-01", "02-01", "03-01")),
        ("31_january", "2031-01-31T00:00:00+00:00", ("01-01", "02-01", "03-01", "04-01")),
        # Still December in UTC, which is what the partitions follow.
        ("other_zone", "2031-01-01T06:59:00+07:00", ("12-01", "01-01", "02-01", "03-01")),
    ],
)
def test_months_have_no_gap_and_no_overlap(no_months, today, _case, now, months):
    today(now)

    _run()

    found = sorted(bounds.split("'")[1::2] for name, bounds in _bounds().items() if name != DEFAULT)
    assert [begin[5:10] for begin, _ in found] == list(months)
    assert [end for _, end in found[:-1]] == [begin for begin, _ in found[1:]]


def test_created_partition_is_like_those_of_the_migration(no_months):
    """The same columns and rules, and the parent's primary key."""
    _add_partition(f"{TABLE}_2031_05", "2031-05-01", "2031-06-01")
    _run()

    def shape(name):
        columns = _sql(
            "SELECT attname, atttypid, atttypmod, attnotnull, attstorage FROM pg_attribute"
            " WHERE attrelid = %s::regclass AND attnum > 0 ORDER BY attnum",
            [name],
        )
        rules = _sql(
            "SELECT contype, pg_get_constraintdef(oid), conislocal, coninhcount, conparentid"
            " FROM pg_constraint WHERE conrelid = %s::regclass ORDER BY contype",
            [name],
        )
        return columns, rules

    assert shape(f"{TABLE}_2031_07") == shape(f"{TABLE}_2031_05")


def _command_in_a_process():
    environment = {
        **os.environ,
        "DJANGO_SETTINGS_MODULE": "tests.settings",
        "RULE_ENGINE_TEST_DB_NAME": connection.settings_dict["NAME"],
    }
    return subprocess.Popen(
        [sys.executable, "-m", "django", COMMAND],
        env=environment,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def test_two_processes_at_once_create_each_month_once(real_months):
    expected = _bounds()
    for name in _months():
        _sql(f"DROP TABLE {name}")

    processes = [_command_in_a_process() for _ in range(2)]
    results = [process.communicate(timeout=60) for process in processes]

    assert [
        (process.returncode, err) for process, (_, err) in zip(processes, results, strict=True)
    ] == [
        (0, ""),
        (0, ""),
    ]
    assert _bounds() == expected
    created = [line for out, _ in results for line in out.splitlines() if "Created" in line]
    assert sorted(created) == [f"Created {name}." for name in sorted(expected) if name != DEFAULT]


def test_all_who_saw_the_month_missing_create_it_once(real_months):
    """Each has already read the catalog, so only the check under the lock can help."""
    month = partitions.month_of(clock.now())
    name = partitions.partition_name(month)
    _sql(f"DROP TABLE {name}")

    with ThreadPoolExecutor(max_workers=6) as pool:
        futures = [_in_thread(pool, partitions.create, month) for _ in range(6)]
        results = [future.result() for future in futures]

    assert sorted(results, key=str) == [0, None, None, None, None, None]
    assert name in _months()


def test_table_with_the_name_of_a_month_is_left_alone(no_months):
    """It is not a partition, and nobody knows what it is. The other months are not held up."""
    stray = f"{TABLE}_2031_07"
    _sql(f"CREATE TABLE {stray} (note text)")
    _sql(f"INSERT INTO {stray} VALUES ('keep')")

    with pytest.raises(CommandError) as error:
        _run("--drop-expired")

    assert str(error.value) == f'{stray}: relation "{stray}" already exists'
    assert _sql(f"SELECT * FROM {stray}") == [("keep",)]
    assert _months() == WINDOW - {stray}


# ------------------------------------------------------------------------------- rows without a month


def test_run_ends_without_its_partition_and_the_command_takes_the_row_over(make_flow, start, ended):
    now = clock.now().astimezone(UTC)
    name = f"{TABLE}_{now:%Y_%m}"
    _sql(f"DROP TABLE {name}")
    run = start(make_flow(SIMPLE))
    assert run.status == RunStatus.SUCCEEDED
    record = FlowAudit.objects.get()
    assert record.run_id == run.pk
    assert [step.step for step in audit.read_trail(record).steps] == ["e"]
    before = _rows()
    assert _rows(DEFAULT) == before

    out, err = _run()

    assert (_rows(), _rows(name), _rows(DEFAULT)) == (before, before, [])
    assert out[0] == f"Created {name}. It took over 1 row(s) from the default partition."
    assert err == []


def test_takes_over_exactly_the_rows_of_each_month(no_months, ended):
    """A month that nobody created in time gets its partition later, or it would never expire."""
    march = ended("2031-03-31T23:59:59.999999+00:00")
    june = [ended("2031-06-01T00:00:00+00:00"), ended("2031-06-30T23:59:59.999999+00:00")]
    july = ended("2031-07-01T00:00:00+00:00")
    before = _rows()

    _run()

    assert _months() == WINDOW | {f"{TABLE}_2031_03"}
    assert _rows() == before
    assert _rows(DEFAULT) == []
    found = {name: {row[0] for row in _rows(name)} for name in _months() if _rows(name)}
    assert found == {
        f"{TABLE}_2031_03": {march.run_id},
        f"{TABLE}_2031_06": {row.run_id for row in june},
        f"{TABLE}_2031_07": {july.run_id},
    }


def test_nothing_is_lost_when_taking_over_fails(no_months, ended):
    ended("2031-06-10T00:00:00+00:00")
    before = _rows(DEFAULT)
    # Covers a part of June, so June cannot get a partition of its own.
    _add_partition("odd", "2031-06-20", "2031-06-25")

    with pytest.raises(CommandError) as error:
        _run()

    name = f"{TABLE}_2031_06"
    assert str(error.value) == f'{name}: partition "{name}" would overlap partition "odd"'
    assert _rows(DEFAULT) == before
    assert _months() == WINDOW - {name} | {"odd"}


@pytest.fixture
def month_missing(real_months):
    """This month has no partition, for real. Returns its number and its name."""
    month = partitions.month_of(clock.now())
    name = partitions.partition_name(month)
    _sql(f"DROP TABLE {name}")
    return month, name


def test_waits_for_a_run_that_is_just_ending(month_missing, ended):
    month, name = month_missing
    with ThreadPoolExecutor(max_workers=1) as pool:
        with transaction.atomic():
            row = ended(clock.now().isoformat())
            creating = _in_thread(pool, partitions.create, month)
            _wait_until(_is_someone_waiting_for_the_table)
        assert creating.result() == 1

    assert [found[0] for found in _rows(name)] == [row.run_id]
    assert _rows(DEFAULT) == []


def test_run_that_ends_during_the_move_goes_to_the_new_partition(month_missing, make_flow, start):
    month, name = month_missing
    flow = make_flow(SIMPLE)
    early = start(flow)
    late = start(flow, mode="async")
    moved, go_on = threading.Event(), threading.Event()

    def pause(execute, sql, params, many, context):
        if "ATTACH PARTITION" in sql:
            moved.set()
            assert go_on.wait(20)
        return execute(sql, params, many, context)

    def create():
        with connection.execute_wrapper(pause):
            return partitions.create(month)

    with ThreadPoolExecutor(max_workers=2) as pool:
        creating = _in_thread(pool, create)
        assert moved.wait(20)
        ending = _in_thread(pool, runner.advance_run, late.pk)
        try:
            _wait_until(_is_someone_waiting_for_the_table)
        finally:
            go_on.set()
        assert (creating.result(), ending.result()) == (1, True)

    assert FlowRun.objects.get(pk=late.pk).status == RunStatus.SUCCEEDED
    assert {row[0] for row in _rows(name)} == {early.pk, late.pk}
    assert _rows(DEFAULT) == []


def test_every_run_has_one_trail_when_many_end_during_the_command(month_missing, make_flow, start):
    _, name = month_missing
    flow = make_flow(SIMPLE)
    runs = [start(flow, mode="async").pk for _ in range(60)]

    with ThreadPoolExecutor(max_workers=8) as pool:
        ending = [_in_thread(pool, runner.advance_run, pk) for pk in runs[:30]]
        command = _in_thread(pool, _run)
        ending += [_in_thread(pool, runner.advance_run, pk) for pk in runs[30:]]
        assert [future.result() for future in ending] == [True] * 60
        command.result()

    assert sorted(row[0] for row in _rows(name)) == sorted(runs)
    assert _rows(DEFAULT) == []


@pytest.mark.parametrize("arguments", [(), ("--drop-expired",)])
def test_gives_up_when_the_table_is_busy(month_missing, ended, monkeypatch, arguments):
    """A waiting command holds up every run that wants to end, so it must not wait for long."""
    monkeypatch.setattr(partitions, "LOCK_TIMEOUT", "100ms")
    ended(clock.now().isoformat())
    before = (_bounds(), _rows(DEFAULT))

    with ThreadPoolExecutor(max_workers=1) as pool, transaction.atomic():
        assert FlowAudit.objects.count() == 1  # a long report that has the table open
        with pytest.raises(CommandError) as error:
            _in_thread(pool, _run, *arguments).result(timeout=20)

    assert str(error.value) == (
        "Gave up, run it again later: canceling statement due to lock timeout"
    )
    assert (_bounds(), _rows(DEFAULT)) == before


# ------------------------------------------------------------------------------- dropping


def test_only_lists_what_is_past_retention(three_old_months):
    recent, limit, old = three_old_months
    before = _rows()

    out, err = _run()

    assert out[-1] == (
        f"{old} is past the retention of 13 months. Use --drop-expired to delete it for good."
    )
    assert [line for line in out if recent in line or limit in line] == []
    assert err == []
    assert _months() == WINDOW | {recent, limit, old}
    assert _rows() == before


def test_drops_only_what_is_past_retention(three_old_months):
    recent, limit, old = three_old_months
    before = {name: _rows(name) for name in (recent, limit)}

    out, err = _run("--drop-expired")

    assert out[-2:] == [f"{old} is past the retention of 13 months.", f"Dropped {old}."]
    assert err == []
    assert _bounds().keys() == WINDOW | {DEFAULT, recent, limit}
    assert {name: _rows(name) for name in (recent, limit)} == before
    assert len(_rows()) == 4


@pytest.mark.parametrize(
    ("_case", "now", "is_kept"),
    [
        ("last_day_is_the_limit", "2031-06-30T00:00:00+00:00", True),
        ("last_moment", "2031-06-30T23:59:59.999999+00:00", True),
        ("other_zone", "2031-07-01T06:59:00+07:00", True),
        ("a_moment_later", "2031-07-01T00:00:00+00:00", False),
    ],
)
def test_month_is_kept_until_its_last_moment_is_past_retention(
    no_months, today, ended, _case, now, is_kept
):
    name = f"{TABLE}_2030_05"
    _add_partition(name, "2030-05-01", "2030-06-01")
    ended("2030-05-31T23:59:59.999999+00:00")
    today(now)

    _run("--drop-expired")

    assert (name in _months()) is is_kept
    assert FlowAudit.objects.exists() is is_kept


def test_retention_is_a_setting(three_old_months):
    recent, limit, old = three_old_months

    with override_settings(RULE_ENGINE_AUDIT_RETENTION_MONTHS=12):
        _run("--drop-expired")

    assert _months() == WINDOW | {recent}


@pytest.mark.parametrize("retention", [0, -1, "13", "", "a year", 13.0, float("nan"), True, None])
def test_refuses_a_retention_that_is_not_a_number_of_months(three_old_months, retention):
    before = (_bounds(), _rows())

    with override_settings(RULE_ENGINE_AUDIT_RETENTION_MONTHS=retention):
        with pytest.raises(CommandError) as error:
            _run("--drop-expired")

    assert str(error.value) == (
        "RULE_ENGINE_AUDIT_RETENTION_MONTHS must be a whole number of months, 1 or more, "
        f"not {retention!r}."
    )
    assert (_bounds(), _rows()) == before


@pytest.mark.parametrize(
    ("_case", "name", "begin", "end", "extra"),
    [
        ("name_is_old_but_rows_are_new", f"{TABLE}_2020_01", "2031-04-01", "2031-05-01", ""),
        ("other_name", f"{TABLE}_2020_01_copy", "2020-01-01", "2020-02-01", ""),
        ("name_of_another_month", f"{TABLE}_2020_02", "2020-01-01", "2020-02-01", ""),
        ("reaches_into_recent_months", f"{TABLE}_2020_01", "2020-01-01", "2031-05-01", ""),
        ("half_a_month", f"{TABLE}_2020_01", "2020-01-01", "2020-01-16", ""),
        ("no_lower_end", f"{TABLE}_2020_01", None, "2020-02-01", ""),
        (
            "has_partitions_itself",
            f"{TABLE}_2020_01",
            "2020-01-01",
            "2020-02-01",
            "PARTITION BY HASH (run_id)",
        ),
    ],
)
def test_partition_that_is_not_a_month_is_reported_and_left_alone(
    no_months, _case, name, begin, end, extra
):
    if begin is None:
        _sql(
            f"CREATE TABLE {name} PARTITION OF {TABLE}"
            f" FOR VALUES FROM (MINVALUE) TO ('{end} 00:00:00+00')"
        )
    else:
        _add_partition(name, begin, end, extra=extra)

    out, err = _run("--drop-expired")

    assert err == [f"{name} is not a monthly partition of the audit table. It was left alone."]
    assert out[-1] == "No partition is past the retention of 13 months."
    assert _months() == WINDOW | {name}


def test_partition_in_another_schema_is_left_alone(no_months):
    _sql("CREATE SCHEMA archive")
    name = f"{TABLE}_2020_01"
    _add_partition(f"archive.{name}", "2020-01-01", "2020-02-01")

    _, err = _run("--drop-expired")

    assert err == [f"{name} is not a monthly partition of the audit table. It was left alone."]
    assert _months() == WINDOW | {f"archive.{name}"}


def test_table_that_only_has_the_name_of_an_old_month_is_left_alone(no_months):
    name = f"{TABLE}_2020_01"
    _sql(f"CREATE TABLE {name} (LIKE {TABLE})")

    _, err = _run("--drop-expired")

    assert err == []
    assert _sql("SELECT to_regclass(%s)::text", [name]) == [(name,)]


def test_partition_that_something_depends_on_is_left_alone(three_old_months):
    """Dropping never takes other objects with it."""
    *kept, old = three_old_months
    _sql(f"CREATE VIEW report AS SELECT run_id FROM {old}")
    before = _rows()

    with pytest.raises(CommandError) as error:
        _run("--drop-expired")

    assert str(error.value) == (
        f"{old}: cannot drop table {old} because other objects depend on it"
    )
    assert _months() == WINDOW | {*kept, old}
    assert _rows() == before


def test_checks_again_under_the_lock_before_dropping(three_old_months):
    """What was listed may have been replaced by the time the lock is there."""
    *_, old = three_old_months
    this_month = partitions.month_of(clock.now())
    (listed,) = partitions.read_catalog().expired(this_month, 13)
    _sql(f"DROP TABLE {old}")
    _add_partition(old, "2030-04-01", "2030-04-20")

    assert partitions.drop_expired(listed.month, this_month, 13) is False

    assert old in _months()


def test_month_that_another_copy_has_dropped_costs_no_other_month(three_old_months):
    _, limit, old = three_old_months
    this_month = partitions.month_of(clock.now())
    dropped = partitions.month_of(datetime.fromisoformat("2030-04-01T00:00:00+00:00"))
    # With 12 months the other one is past retention as well.
    assert partitions.drop_expired(dropped, this_month, 12) is True
    assert old not in _months()

    assert partitions.drop_expired(dropped, this_month, 12) is False

    assert limit in _months()


def test_reads_the_bounds_right_whatever_the_settings_of_the_session(three_old_months):
    recent, limit, old = three_old_months
    _sql("SET LOCAL TimeZone = 'Asia/Ho_Chi_Minh'")
    _sql("SET LOCAL DateStyle = 'SQL, DMY'")

    out, err = _run("--drop-expired")

    assert (out[-1], err) == (f"Dropped {old}.", [])
    assert _months() == WINDOW | {recent, limit}
