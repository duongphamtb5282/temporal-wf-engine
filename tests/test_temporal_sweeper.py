"""The sweeper tells a runtime what it missed, records outages and ends lost runs (TMP-06)."""

import logging
import os
import re
import signal
import subprocess
import sys
import threading
import uuid
from datetime import timedelta

import pytest
from django.core.management import CommandError, call_command
from django.db import connection, transaction

from flow_common import clock
from flow_core.audit import seal as audit
from flow_core.domain.semantics.trail import Step
from flow_core.execution import runtime, service
from flow_core.models import (
    ControlAction,
    FlowAudit,
    FlowRun,
    KeyState,
    ReceiptState,
    RunStatus,
    RuntimeBudget,
    RuntimeOutage,
    StepKind,
    StepReceipt,
)
from flow_temporal import claims, reconciler, resend, sweeper
from flow_temporal.reconciler import reconcile
from flow_temporal.sweeper import RuntimeRound

from .flows import keyed_flow
from .hooks import OPERATOR
from .runtimes import REMOTE, FakeRuntime
from .threads import crew

OTHER = "temporal:us-1"
WAITING = {
    "start": "wait",
    "steps": {
        "wait": {"type": "await_signal", "signal": "go", "next": "done"},
        "done": {"type": "end", "outcome": "ok"},
    },
}
ORDER = {"order_id": "7"}
SECRET = "marker-4711"
DOWN = runtime.RuntimeUnavailable("no answer")
REFUSED = runtime.RuntimeMisconfigured("bad certificate")
OPEN = [
    RunStatus.PENDING,
    RunStatus.RUNNING,
    RunStatus.WAITING,
    RunStatus.FORKED,
    RunStatus.COMPENSATING,
]
FINAL = [
    RunStatus.SUCCEEDED,
    RunStatus.FAILED,
    RunStatus.COMPENSATED,
    RunStatus.COMPENSATION_FAILED,
]

committed = pytest.mark.django_db(transaction=True)

# Most tests are in one transaction. Then the process that writes a row never tells the runtime,
# as if it had died after the commit.


@pytest.fixture
def flow(make_remote_flow, all_clocks):
    return make_remote_flow(WAITING)


@pytest.fixture
def untold(flow, start):
    """A run whose start nobody told the runtime."""
    return start(flow)


@pytest.fixture
def known(untold, all_clocks):
    """A run that the runtime has accepted, and that was not looked up for long."""
    _set(untold, runtime_ack_at=clock.now(), status=RunStatus.RUNNING)
    all_clocks(1000)
    return untold


@pytest.fixture
def send(scope, principal):
    return lambda run: service.send_signal(scope, run.pk, "go", {}, principal=principal)


@pytest.fixture
def cancel(scope):
    return lambda run: service.cancel_run(scope, run.pk, principal=OPERATOR)


def _set(run, **values):
    FlowRun.objects.filter(pk=run.pk).update(**values)
    run.refresh_from_db()


def _copies(run, number, **values):
    """Other runs like it, the first one the oldest."""
    fields = {field.attname: getattr(run, field.attname) for field in FlowRun._meta.concrete_fields}
    rows = [FlowRun(**{**fields, **values, "id": uuid.uuid4()}) for _ in range(number)]
    FlowRun.objects.bulk_create(rows)
    for position, row in enumerate(rows):
        created_at = run.created_at + timedelta(milliseconds=position)
        FlowRun.objects.filter(pk=row.pk).update(created_at=created_at)
    return [row.pk for row in rows]


def _ack(row, column="runtime_ack_at"):
    return type(row).objects.values_list(column, flat=True).get(pk=row.pk)


def _logged(caplog):
    return [(record.levelno, record.getMessage()) for record in caplog.records]


# ------------------------------------------------------------------------------- telling again


def test_start_is_told_again(untold, remote, all_clocks):
    all_clocks(5)

    assert resend.resend(REMOTE) is True

    assert remote.calls == [("start", untold.pk)]
    assert _ack(untold) == clock.now()
    assert resend.resend(REMOTE) is False
    assert remote.calls == [("start", untold.pk)]


def test_row_that_was_just_written_is_left_to_its_own_process(untold, send, remote, all_clocks):
    send(untold)
    all_clocks(4.9)

    assert resend.resend(REMOTE) is False

    assert remote.calls == []


def test_signal_is_told_again(known, send, remote, all_clocks):
    sent = send(known)
    all_clocks(5)

    resend.resend(REMOTE)

    assert remote.calls == [("signal", sent.pk)]
    assert _ack(sent) == clock.now()


def test_cancel_is_told_again_a_moment_after_it_was_written(known, cancel, remote, all_clocks):
    cancel(known)

    assert resend.resend(REMOTE) is False
    all_clocks(5)
    resend.resend(REMOTE)

    assert remote.calls == [("cancel", known.pk)]
    assert _ack(known, "cancel_ack_at") == clock.now()


def test_start_is_told_before_the_cancel(untold, cancel, remote, all_clocks):
    cancel(untold)
    all_clocks(5)

    resend.resend(REMOTE)

    assert remote.calls == [("start", untold.pk), ("cancel", untold.pk)]
    untold.refresh_from_db()
    assert untold.runtime_ack_at == untold.cancel_ack_at == clock.now()


@pytest.mark.parametrize("status", FINAL)
def test_run_that_has_ended_is_not_told_anything(untold, send, remote, all_clocks, status):
    sent = send(untold)
    _set(untold, status=status, cancel_requested=True)
    all_clocks(5)

    resend.resend(REMOTE)

    assert remote.calls == []
    assert _ack(sent) == clock.now()
    assert _ack(untold) is None


def test_runs_of_other_runtimes_are_not_told(make_flow, start, send, remote, all_clocks):
    ours = start(make_flow(WAITING))
    signal_of_ours = send(ours)
    _copies(ours, 1, runtime=OTHER)
    all_clocks(100)

    assert resend.resend(REMOTE) is False

    assert remote.calls == []
    assert (_ack(ours), _ack(signal_of_ours)) == (None, None)


def test_signal_of_a_run_that_waits_for_its_key_is_told_when_it_has_it(
    make_remote_flow, start, send, remote, all_clocks
):
    flow = make_remote_flow(keyed_flow("queue"))
    first, second = start(flow, ORDER), start(flow, ORDER)
    _set(first, runtime_ack_at=clock.now())
    sent = send(second)
    all_clocks(100)

    assert resend.resend(REMOTE) is False
    assert remote.calls == []
    service.finalize.end_run(first, first.claim_epoch, RunStatus.SUCCEEDED)
    second.refresh_from_db()
    assert (second.key_state, second.runtime_queued_at) == (KeyState.HOLDING, clock.now())
    resend.resend(REMOTE)
    all_clocks(5)
    resend.resend(REMOTE)

    # The start was left to the process that gave the run its key.
    assert remote.calls == [("signal", sent.pk), ("start", second.pk)]


# ----------------------------------------------------------------- order, fairness and the rate


def test_oldest_comes_first(untold, remote, all_clocks):
    pks = _copies(untold, 5)
    FlowRun.objects.filter(pk=untold.pk).delete()
    all_clocks(10)

    resend.resend(REMOTE)

    assert remote.calls == [("start", pk) for pk in pks]


def test_scope_with_one_row_does_not_wait_for_one_with_many(untold, remote, all_clocks):
    _copies(untold, 300)
    [lonely] = _copies(untold, 1, scope="small")
    FlowRun.objects.filter(pk=lonely).update(created_at=untold.created_at + timedelta(seconds=9))
    all_clocks(20)

    resend.resend(REMOTE)

    assert ("start", lonely) in remote.calls[:2]
    assert len(remote.calls) > claims.BATCH // 2


def test_every_scope_has_its_turn_if_there_are_more_than_fit(
    untold, remote, all_clocks, monkeypatch
):
    monkeypatch.setattr(claims, "BATCH", 1)
    for scope in ("a", "b"):
        _copies(untold, 80, scope=scope)
    [lonely] = _copies(untold, 1, scope="z")
    all_clocks(20)

    for _ in range(60):  # it is not among them once in 10 billion times
        resend.resend(REMOTE)

    assert ("start", lonely) in remote.calls


def test_runs_and_signals_do_not_wait_for_each_other(known, send, remote, all_clocks):
    _copies(known, 100, runtime_ack_at=None)
    sent = [send(known) for _ in range(100)]
    all_clocks(5)

    resend.resend(REMOTE)

    told = [method for method, _ in remote.calls]
    assert (told.count("start"), told.count("signal")) == (25, 25)
    assert [pk for method, pk in remote.calls if method == "signal"] == [
        each.pk for each in sent[:25]
    ]


def test_rate_holds_for_all_sweepers_together(untold, remote, all_clocks, settings):
    settings.FLOW_TEMPORAL_RESENDS_PER_SECOND = 10
    _copies(untold, 100)
    all_clocks(6)

    first = [resend.resend(REMOTE) for _ in range(4)]
    assert len(remote.calls) == 10
    all_clocks(0.5)
    resend.resend(REMOTE)
    resend.resend(REMOTE)

    assert first == [True, False, False, False]
    assert len(remote.calls) == 15


def test_rate_of_zero_stops_it(untold, known, remote, settings):
    settings.FLOW_TEMPORAL_RESENDS_PER_SECOND = 0
    settings.FLOW_TEMPORAL_CHECKS_PER_SECOND = 0

    assert (resend.resend(REMOTE), reconcile(REMOTE)) == (False, False)

    assert remote.calls == []


def test_wrong_clock_of_another_process_does_not_stop_it(untold, remote, all_clocks):
    all_clocks(5)
    RuntimeBudget.objects.create(
        runtime=REMOTE, work="resend", used_until=clock.now() + timedelta(days=1)
    )

    resend.resend(REMOTE)

    assert remote.calls == [("start", untold.pk)]


@committed
def test_many_sweepers_tell_each_row_once_and_hold_no_lock(flow, start, remote, all_clocks):
    remote.error = DOWN
    first = start(flow)
    pks = {first.pk, *_copies(first, 99)}
    remote.error = None
    remote.calls.clear()
    all_clocks(5)
    locked = []
    tell = remote.start

    def look(run):
        rows = FlowRun.objects.filter(pk__in=pks)
        with transaction.atomic():
            free = rows.select_for_update(skip_locked=True).count()
        locked.append(100 - free)
        tell(run)

    remote.start = look

    with crew(4) as at_once:
        for _ in range(4):
            at_once(*[lambda: resend.resend(REMOTE)] * 4)
            all_clocks(1)

    assert sorted(pk for _, pk in remote.calls) == sorted(pks)
    # Now and then another one is just claiming its next rows.
    assert min(locked) == 0 and locked.count(0) > 50


@committed
def test_row_that_is_locked_is_skipped(flow, start, remote, all_clocks):
    remote.error = DOWN
    busy, free = start(flow), start(flow)
    remote.error = None
    remote.calls.clear()
    all_clocks(5)

    with transaction.atomic(), crew(1) as at_once:
        FlowRun.objects.select_for_update().get(pk=busy.pk)
        at_once(lambda: resend.resend(REMOTE))

    assert remote.calls == [("start", free.pk)]


# ---------------------------------------------------------------- a runtime that does not take it


@pytest.mark.parametrize("error", [DOWN, REFUSED], ids=["unavailable", "misconfigured"])
def test_first_refusal_stops_the_batch_and_keeps_the_rows(untold, remote, all_clocks, error):
    _copies(untold, 3)
    all_clocks(6)
    remote.error = error

    with pytest.raises(runtime.RuntimeUnavailable):
        resend.resend(REMOTE)

    [(_, refused)] = remote.calls
    assert FlowRun.objects.filter(runtime_ack_at__isnull=True).count() == 4
    remote.error = None
    remote.calls.clear()
    resend.resend(REMOTE)
    # The one that was refused may be the reason, so it is not first again.
    assert ("start", refused) not in remote.calls
    assert len(remote.calls) == 3
    all_clocks(claims.CLAIM_SECONDS)
    assert resend.resend(REMOTE) is False
    all_clocks(5)
    resend.resend(REMOTE)
    assert remote.calls[3:] == [("start", refused)]


def test_misconfigured_runtime_is_an_error_in_the_log_at_once(untold, remote, all_clocks, caplog):
    all_clocks(5)
    remote.error = REFUSED

    with pytest.raises(runtime.RuntimeUnavailable):
        resend.resend(REMOTE)

    text = f"Runtime {REMOTE} did not take the start of run {untold.pk}: bad certificate"
    assert _logged(caplog) == [(logging.ERROR, text)]
    assert _ack(untold) is None


def test_row_that_always_fails_does_not_block_the_others(untold, remote, all_clocks, caplog):
    others = _copies(untold, 3)
    FlowRun.objects.filter(pk=untold.pk).update(created_at=untold.created_at - timedelta(seconds=1))
    all_clocks(6)
    tell = remote.start

    def fail(run):
        tell(run)
        if run.pk == untold.pk:
            raise ValueError(SECRET)

    remote.start = fail

    resend.resend(REMOTE)
    resend.resend(REMOTE)

    assert remote.calls == [("start", pk) for pk in (untold.pk, *others)]
    assert _ack(untold) is None
    assert SECRET not in caplog.text


@pytest.mark.parametrize("what", ["start", "signal", "cancel"])
def test_closed_run_that_is_still_open_here_goes_to_the_reconciler(
    untold, send, cancel, remote, all_clocks, what
):
    row, column = untold, "runtime_ack_at"
    if what != "start":
        _set(untold, runtime_ack_at=clock.now(), status=RunStatus.RUNNING)
    if what == "signal":
        row = send(untold)
    if what == "cancel":
        cancel(untold)
        column = "cancel_ack_at"
    all_clocks(5)
    remote.error = runtime.RunClosed("ended")

    resend.resend(REMOTE)

    assert _ack(row, column) == clock.now()
    assert resend.resend(REMOTE) is False
    assert remote.calls == [(what, row.pk)]
    untold.refresh_from_db()
    assert untold.status in OPEN
    remote.error = None
    remote.closed = {untold.pk}
    all_clocks(400)
    reconcile(REMOTE)
    untold.refresh_from_db()
    assert (untold.status, untold.error_code) == (RunStatus.FAILED, "RUNTIME_LOST")


# ---------------------------------------------------------------------------------- lost runs


def test_open_run_is_seen(known, remote, all_clocks):
    assert reconcile(REMOTE) is True

    known.refresh_from_db()
    assert (known.status, known.heartbeat_at) == (RunStatus.RUNNING, clock.now())
    all_clocks(299)
    assert reconcile(REMOTE) is False
    all_clocks(1)
    assert reconcile(REMOTE) is True
    assert remote.calls == [("is_open", known.pk)] * 2


EVENTS = []


def sink(name, run_pk):
    EVENTS.append((name, run_pk))


@pytest.mark.parametrize("status", OPEN)
def test_lost_run_ends(known, remote, status, settings, caplog, django_capture_on_commit_callbacks):
    EVENTS.clear()
    settings.FLOW_EVENT_SINK = "tests.test_temporal_sweeper.sink"
    _set(known, status=status)
    remote.closed = {known.pk}

    with django_capture_on_commit_callbacks(execute=True):
        reconcile(REMOTE)

    known.refresh_from_db()
    undoing = status == RunStatus.COMPENSATING
    ended_as = RunStatus.COMPENSATION_FAILED if undoing else RunStatus.FAILED
    assert (known.status, known.error_code, known.error_category, known.needs_attention) == (
        ended_as,
        "RUNTIME_LOST",
        "INTERNAL",
        True,
    )
    assert known.finished_at == clock.now()
    record = FlowAudit.objects.get()
    assert (record.run_id, record.status, record.error_code) == (
        known.pk,
        ended_as,
        "RUNTIME_LOST",
    )
    event = "run.compensation_failed" if undoing else "run.completed"
    assert EVENTS == [(event, str(known.pk))]
    assert _logged(caplog) == [(logging.ERROR, f"Runtime {REMOTE} has lost run {known.pk}.")]


def test_trail_of_a_lost_run_has_what_the_receipts_show(known, send, cancel, remote):
    def receipt(step, state, **values):
        StepReceipt.objects.create(run=known, step_key=step, state=state, **values)

    receipt("pay", ReceiptState.DONE, saved={"card": SECRET}, build_id="b1")
    receipt("ship", ReceiptState.SENT, branch_key="fork:a", attempt=2)
    receipt("mail", ReceiptState.VOID)
    receipt("post", ReceiptState.ABANDONED)
    receipt("pay", ReceiptState.DONE, kind=StepKind.COMPENSATION)
    send(known)
    cancel(known)
    remote.closed = {known.pk}

    reconcile(REMOTE)

    trail = audit.read_trail(FlowAudit.objects.get())
    at = 1_000_000
    unknown = "unknown"
    assert trail.steps == (
        Step("pay", "SUCCEEDED", at_ms=at, build="b1"),
        Step("ship", "UNKNOWN", branch="fork:a", attempt=2, at_ms=at, build=unknown),
        Step("pay", "SUCCEEDED", kind="COMPENSATION", at_ms=at, build=unknown),
    )
    assert [(each.name, each.received_ms) for each in trail.signals] == [("go", at)]
    assert [each.action for each in trail.controls] == [ControlAction.CANCEL]
    # An operator needs them to find out what happened.
    assert StepReceipt.objects.count() == 5


def test_lost_run_keeps_its_key_until_an_operator_releases_it(
    make_remote_flow, start, remote, all_clocks
):
    flow = make_remote_flow(keyed_flow("queue"))
    first, second = start(flow, ORDER), start(flow, ORDER)
    _set(first, runtime_ack_at=clock.now())
    all_clocks(300)
    remote.closed = {first.pk}

    reconcile(REMOTE)

    first.refresh_from_db()
    second.refresh_from_db()
    assert (first.status, first.key_state) == (RunStatus.FAILED, KeyState.HOLDING)
    assert second.status == RunStatus.QUEUED


def test_run_whose_start_is_not_acknowledged_is_never_lost(untold, remote, all_clocks):
    remote.closed = {untold.pk}
    all_clocks(100_000)

    assert reconcile(REMOTE) is False

    untold.refresh_from_db()
    assert (untold.status, remote.calls) == (RunStatus.PENDING, [])


@pytest.mark.parametrize(
    ("_case", "meanwhile"),
    [
        ("it_ended", {"status": RunStatus.SUCCEEDED}),
        ("it_was_seen", {"heartbeat_at": "now"}),
        ("it_is_to_start_again", {"runtime_ack_at": None}),
        ("it_went_on", {"status": RunStatus.COMPENSATING}),
    ],
)
def test_run_to_which_something_happened_meanwhile_is_not_lost(known, remote, _case, meanwhile):
    values = {name: clock.now() if value == "now" else value for name, value in meanwhile.items()}

    def is_open(run):
        _set(known, **values)
        return False

    remote.is_open = is_open

    reconcile(REMOTE)

    known.refresh_from_db()
    assert (known.error_code, known.needs_attention) == ("", False)
    assert FlowAudit.objects.exists() is False


@committed
def test_run_with_a_step_under_way_is_not_lost_and_not_waited_for(flow, start, remote, all_clocks):
    run = start(flow)
    all_clocks(300)
    remote.closed = {run.pk}

    def is_open(_):
        together.wait(10)  # a step locks the run now
        together.wait(10)
        return False

    together = threading.Barrier(2)
    remote.is_open = is_open
    with crew(1) as at_once, transaction.atomic():
        thread = threading.Thread(target=lambda: at_once(lambda: reconcile(REMOTE)))
        thread.start()
        together.wait(10)
        FlowRun.objects.raw("SELECT id FROM flow_core_flowrun WHERE id = %s FOR SHARE", [run.pk])[
            0
        ]
        together.wait(10)
        thread.join(10)
        assert not thread.is_alive()

    run.refresh_from_db()
    assert run.status == RunStatus.PENDING


@pytest.mark.parametrize("error", [DOWN, REFUSED], ids=["unavailable", "misconfigured"])
def test_no_run_is_judged_if_the_runtime_stops_answering(known, remote, caplog, error):
    _copies(known, 2)
    answered = []

    def is_open(run):
        answered.append(run.pk)
        if len(answered) == 2:
            raise error
        return False

    remote.is_open = is_open

    with pytest.raises(type(error)):
        reconcile(REMOTE)

    assert set(FlowRun.objects.values_list("status", flat=True)) == {RunStatus.RUNNING}
    level = logging.ERROR if error is REFUSED else logging.WARNING
    text = f"Runtime {REMOTE} did not look up run {answered[1]}: {error}"
    assert _logged(caplog) == [(level, text)]


@pytest.mark.parametrize(("ended_ago", "is_judged"), [(None, False), (299, False), (300, True)])
def test_no_run_is_judged_during_an_outage_or_right_after(known, remote, ended_ago, is_judged):
    ended_at = None if ended_ago is None else clock.now() - timedelta(seconds=ended_ago)
    RuntimeOutage.objects.create(
        runtime=REMOTE, started_at=clock.now() - timedelta(hours=1), ended_at=ended_at
    )
    RuntimeOutage.objects.create(runtime=OTHER, started_at=clock.now())
    remote.closed = {known.pk}

    assert reconcile(REMOTE) is is_judged

    known.refresh_from_db()
    assert (known.status == RunStatus.FAILED) is is_judged


def test_no_run_ends_if_the_runtime_has_lost_its_memory(known, remote, caplog):
    """Only one run is due. The others show that it is not the only one."""
    others = _copies(known, 9, heartbeat_at=clock.now())
    remote.closed = {known.pk, *others}

    reconcile(REMOTE)

    assert FlowRun.objects.filter(status=RunStatus.RUNNING).count() == 10
    text = (
        f"Runtime {REMOTE} does not know 10 of 10 open runs. It may have lost its memory, so none"
        " of them was ended."
    )
    assert _logged(caplog) == [(logging.ERROR, text)]


@pytest.mark.parametrize(
    ("_case", "lost", "is_open", "share", "ends"),
    [
        ("too_few_to_doubt", 2, 0, 0.2, True),
        ("three_of_three", 3, 0, 0.2, False),
        ("a_fifth", 3, 12, 0.2, True),
        ("more_than_a_fifth", 3, 11, 0.2, False),
        ("allowed_by_an_operator", 10, 0, 1, True),
    ],
)
def test_share_of_missing_runs_decides(known, remote, settings, _case, lost, is_open, share, ends):
    settings.FLOW_TEMPORAL_MAX_LOST_SHARE = share
    missing = {known.pk, *_copies(known, lost - 1)}
    _copies(known, is_open)
    remote.closed = missing

    reconcile(REMOTE)

    ended = FlowRun.objects.filter(status=RunStatus.FAILED)
    assert set(ended.values_list("pk", flat=True)) == (missing if ends else set())


def test_runs_that_just_ended_do_not_count_as_missing(known, remote):
    others = _copies(known, 9, heartbeat_at=clock.now())
    remote.closed = {known.pk, *others}
    look_up = remote.is_open

    def ends_first(run):
        if run.pk in others:
            _set(run, status=RunStatus.SUCCEEDED)
        return look_up(run)

    remote.is_open = ends_first

    reconcile(REMOTE)

    known.refresh_from_db()
    assert known.error_code == "RUNTIME_LOST"


def test_run_that_was_not_seen_for_longest_is_looked_up_first_at_a_limited_rate(
    known, remote, settings
):
    settings.FLOW_TEMPORAL_CHECKS_PER_SECOND = 2
    now = clock.now()
    [late] = _copies(known, 1, heartbeat_at=now - timedelta(seconds=400))
    [later] = _copies(known, 1, heartbeat_at=now - timedelta(seconds=300))

    assert [reconcile(REMOTE), reconcile(REMOTE)] == [True, False]

    assert {pk for _, pk in remote.calls} == {known.pk, late}
    assert FlowRun.objects.get(pk=later).heartbeat_at == now - timedelta(seconds=300)


def test_run_that_cannot_be_looked_up_or_ended_does_not_keep_others(
    known, remote, monkeypatch, caplog
):
    odd, stuck = _copies(known, 2)
    remote.closed = {known.pk, stuck}
    look_up, seal = remote.is_open, audit.seal_given

    def broken(run):
        if run.pk == odd:
            raise ValueError(SECRET)
        return look_up(run)

    def fail(run, trail):
        if run.pk == stuck:
            raise ValueError(SECRET)
        seal(run, trail)

    remote.is_open = broken
    monkeypatch.setattr(audit, "seal_given", fail)

    reconcile(REMOTE)

    status = dict(FlowRun.objects.values_list("pk", "status"))
    assert status == {
        known.pk: RunStatus.FAILED,
        odd: RunStatus.RUNNING,
        stuck: RunStatus.RUNNING,
    }
    assert (logging.ERROR, f"Run {stuck} is lost and cannot be ended: ValueError") in _logged(
        caplog
    )
    assert SECRET not in caplog.text


# ------------------------------------------------------------------------------------ outages


@pytest.fixture
def round_(remote, all_clocks, db):
    return RuntimeRound(REMOTE)


def _outages():
    return list(
        RuntimeOutage.objects.order_by("pk").values_list("runtime", "started_at", "ended_at")
    )


def test_outage_is_one_row_from_the_last_good_probe_to_the_next(round_, remote, all_clocks):
    round_()
    last_good = clock.now()
    all_clocks(10)
    remote.error = DOWN
    round_()
    assert _outages() == [(REMOTE, last_good, None)]
    all_clocks(10)
    round_()
    all_clocks(10)
    remote.error = None

    round_()

    assert _outages() == [(REMOTE, last_good, clock.now())]


@pytest.mark.parametrize("away", [None, 21, 3600])
def test_time_in_which_the_sweeper_was_away_is_no_outage(round_, remote, all_clocks, away):
    if away is not None:
        round_()
        all_clocks(away)
    remote.error = DOWN

    round_()

    assert _outages() == [(REMOTE, clock.now(), None)]


def test_time_is_never_in_two_outages(round_, remote, all_clocks):
    round_()
    all_clocks(4)
    ended_at = clock.now()
    RuntimeOutage.objects.create(
        runtime=REMOTE, started_at=ended_at - timedelta(seconds=9), ended_at=ended_at
    )
    all_clocks(6)
    remote.error = DOWN

    round_()

    assert _outages()[1:] == [(REMOTE, ended_at, None)]


def test_answer_does_not_end_an_outage_that_began_after_the_question(round_, remote, all_clocks):
    def ping():
        all_clocks(1)
        RuntimeOutage.objects.create(runtime=REMOTE, started_at=clock.now())

    remote.ping = ping

    round_()

    assert RuntimeOutage.objects.get().ended_at is None


def test_runtime_is_probed_every_ten_seconds(round_, remote, all_clocks):
    probes = []
    remote.ping = lambda: probes.append(clock.now())

    for _ in range(41):
        round_()
        all_clocks(0.5)

    assert len(probes) == 3


def test_runtime_that_refuses_us_is_out(round_, remote, caplog):
    remote.error = REFUSED

    round_()

    assert _outages() == [(REMOTE, clock.now(), None)]
    assert _logged(caplog) == [(logging.ERROR, f"Runtime {REMOTE} is out: bad certificate")]


def test_error_in_our_own_settings_is_no_outage(
    all_clocks, db, untold, settings, monkeypatch, caplog
):
    settings.FLOW_RUNTIMES = {REMOTE: {"CLASS": "tests.absent.Runtime"}}
    monkeypatch.setattr(runtime, "_remote", {})
    all_clocks(5)

    RuntimeRound(REMOTE)()

    assert _outages() == []
    assert _ack(untold) is None
    text = f"The runtime {REMOTE} cannot be set up (ModuleNotFoundError)."
    assert _logged(caplog) == [(logging.ERROR, f"Runtime {REMOTE} cannot be used: {text}")]


def test_unexpected_error_of_a_probe_is_no_outage(round_, remote, caplog):
    remote.error = ValueError(SECRET)

    round_()

    assert _outages() == []
    assert _logged(caplog) == [(logging.ERROR, f"Runtime {REMOTE} cannot be probed: ValueError")]


def test_nothing_is_asked_of_a_runtime_that_is_out(round_, untold, known, remote, all_clocks):
    remote.error = DOWN

    round_()
    all_clocks(5)
    round_()

    assert remote.calls == []


def test_runtime_that_stops_answering_is_probed_at_once(round_, untold, remote, all_clocks):
    round_()
    all_clocks(5)
    remote.error = DOWN

    round_()
    assert _outages() == []
    round_()

    assert remote.calls == [("start", untold.pk)]
    assert len(_outages()) == 1


# ----------------------------------------------------------------------------------- the loop


def test_job_that_fails_does_not_stop_the_others(remote, all_clocks, db, caplog):
    done = []

    def broken(name):
        raise ValueError(SECRET)

    assert RuntimeRound(REMOTE, (broken, lambda name: not done.append(name)))() is True

    assert done == [REMOTE]
    assert _logged(caplog) == [(logging.ERROR, f"broken for {REMOTE} failed: ValueError")]


@committed
def test_runtime_that_hangs_does_not_delay_another(
    flow, start, settings, monkeypatch, remote, all_clocks
):
    remote.error = DOWN
    ours = start(flow)
    remote.error = None
    all_clocks(5)
    settings.FLOW_RUNTIMES |= {OTHER: {"CLASS": "tests.runtimes.FakeRuntime"}}
    hanging = FakeRuntime(OTHER, {})
    go_on = threading.Event()
    hanging.ping = lambda: go_on.wait(30)
    monkeypatch.setattr(runtime, "_remote", {OTHER: hanging, REMOTE: remote})
    monkeypatch.setattr(sweeper, "ONCE_SECONDS", 3)

    try:
        with pytest.raises(CommandError, match="^A round did not end in time."):
            call_command("flow_temporal_sweeper", "--once")
        assert remote.calls[-1] == ("start", ours.pk)
        assert _ack(ours) == clock.now()
    finally:
        go_on.set()
        for thread in threading.enumerate():
            if "_repeat" in thread.name:
                thread.join(10)


@committed
def test_command_does_one_round_and_puts_the_signals_back(flow, start, remote, all_clocks):
    remote.error = DOWN
    run = start(flow)
    remote.error = None
    all_clocks(5)
    before = signal.getsignal(signal.SIGTERM)

    call_command("flow_temporal_sweeper", "--once")

    assert remote.calls == [("start", run.pk)] * 2
    assert signal.getsignal(signal.SIGTERM) is before


def test_command_needs_a_runtime(settings):
    settings.FLOW_RUNTIMES = {}

    with pytest.raises(CommandError, match="^FLOW_RUNTIMES has no runtime"):
        call_command("flow_temporal_sweeper")


SWEEPER = """
import time
import django
from django.conf import settings
from django.core.management import call_command
django.setup()
settings.FLOW_RUNTIMES = {"temporal:eu-1": {"CLASS": "tests.runtimes.FakeRuntime"}}
from flow_temporal import sweeper
def work():
    print("began", flush=True)
    time.sleep(1)
    print("ended", flush=True)
    return True
sweeper.rounds = lambda: [work]
call_command("flow_temporal_sweeper")
print("stopped", flush=True)
"""


@pytest.mark.parametrize("number", [signal.SIGTERM, signal.SIGINT])
def test_signal_stops_it_after_the_round(number):
    process = subprocess.Popen(
        [sys.executable, "-c", SWEEPER],
        env={**os.environ, "DJANGO_SETTINGS_MODULE": "tests.settings"},
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert process.stdout.readline() == "began\n"
        process.send_signal(number)
        rest, _ = process.communicate(timeout=20)
    finally:
        process.kill()

    assert rest == "ended\nstopped\n"
    assert process.returncode == 0


@committed
def test_round_that_fails_is_repeated(monkeypatch, caplog):
    monkeypatch.setattr(sweeper, "PAUSE_SECONDS", 0.01)
    stop = threading.Event()
    calls = []

    def work():
        calls.append(1)
        if len(calls) == 3:
            stop.set()
        raise ValueError(SECRET)

    assert sweeper.run([work], stop) is True

    text = "A round of the sweeper failed: ValueError"
    assert _logged(caplog) == [(logging.ERROR, text)] * 3


# ------------------------------------------------------------------------------- the queries


def _indexes(query, parameters=None):
    with connection.cursor() as cursor:
        cursor.execute("SET LOCAL enable_seqscan = off")
        cursor.execute(f"EXPLAIN {query}", parameters)
        plan = "\n".join(line for (line,) in cursor.fetchall())
    assert "Seq Scan" not in plan
    return set(re.findall(r"flow(?:run|signal)_\w+", re.sub(r"flow_core_\w+", "", plan)))


def test_queries_read_only_the_indexes_of_the_sweeper(db):
    values = {"runtime": REMOTE, "before": clock.now(), "limit": 25}

    runs = _indexes(resend._RUNS, values)
    signals = _indexes(resend._SIGNALS, values)
    sql, parameters = reconciler._open_runs(REMOTE)[:5].query.sql_with_params()
    assert runs == {"flowrun_remote_untold"}
    assert "flowsignal_remote_untold" in signals
    assert "flowsignal_run_name_dedupe" not in signals
    assert _indexes(sql, parameters) == {"flowrun_remote_seen"}
