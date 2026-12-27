"""Runs that wait for the run before them (AD-34, ADR 0053)."""

import json
import time
from collections import deque
from datetime import timedelta
from io import StringIO

import pytest
from django.core.management import call_command
from django.db import connection, transaction
from django.test.utils import CaptureQueriesContext

from flow_common import clock, events
from flow_common.errors import (
    FlowErrorCode,
    FlowNotFound,
    KeyBusy,
    KeyNotReleasable,
    KeyQueueFull,
    NotCancellable,
    PermissionDenied,
)
from flow_core.execution import concurrency, finalize, service
from flow_core.models import (
    ControlAction,
    FlowControlEvent,
    FlowRun,
    FlowSignal,
    FlowStepRun,
    FlowVersion,
    KeyState,
    RunStatus,
)
from flow_legacy import runner
from flow_legacy.scheduler import process_due

from . import actions
from .fakes import FakeSender, HttpTimeout, json_response
from .flows import keyed_flow
from .hooks import OPERATOR, VIEWER
from .second_person import publish
from .test_postgres_concurrency import _in_threads
from .threads import crew

ORDER = {"order_id": "7"}
OTHER_ORDER = {"order_id": "8"}
HOUR = 3600


@pytest.fixture
def queue(make_flow):
    return make_flow(keyed_flow("queue"))


@pytest.fixture
def latest(make_flow):
    return make_flow(keyed_flow("latest"))


@pytest.fixture
def finish(scope, principal, settle):
    """Let a run that waits for its signal end, and do what is due after that."""

    def go(run):
        service.send_signal(scope, run.pk, "go", {}, principal=principal)
        settle()

    return go


def _post(client, flow, body):
    return client.post(
        f"/flows/flows/{flow.slug}/runs/",
        data=json.dumps(body),
        content_type="application/json",
        headers={"Authorization": "Bearer viewer"},
    )


def _states(*runs):
    """``(status, key_state)`` of each run, as it is in the database."""
    rows = FlowRun.objects.in_bulk([run.pk for run in runs])
    return [(rows[run.pk].status, rows[run.pk].key_state) for run in runs]


ENDED = (RunStatus.SUCCEEDED, KeyState.NONE)
WORKS = (RunStatus.WAITING, KeyState.HOLDING)  # it waits for the signal
READY = (RunStatus.PENDING, KeyState.HOLDING)
QUEUED = (RunStatus.QUEUED, KeyState.WAITING)
FAILED = (RunStatus.FAILED, KeyState.NONE)


# ----------------------------------------------------------------------- one after another


def test_runs_start_in_the_order_they_were_saved(queue, start, settle, finish):
    runs = [start(queue, ORDER) for _ in range(3)]
    settle()
    seen = [_states(*runs)]
    for run in runs:
        finish(run)
        seen.append(_states(*runs))

    assert seen == [
        [WORKS, QUEUED, QUEUED],
        [ENDED, WORKS, QUEUED],
        [ENDED, ENDED, WORKS],
        [ENDED, ENDED, ENDED],
    ]


def test_other_records_do_not_wait(queue, start):
    runs = [start(queue, ORDER), start(queue, ORDER), start(queue, OTHER_ORDER)]

    assert _states(*runs) == [READY, QUEUED, READY]


def test_caller_sees_that_the_run_waits(client, queue, start):
    start(queue, ORDER)

    response = _post(client, queue, {"input": ORDER})

    assert response.status_code == 202
    body = response.json()["run"]
    assert (body["status"], body["key_state"]) == (RunStatus.QUEUED, KeyState.WAITING)


def test_waiting_run_is_never_claimed(queue, start, settle, time_travel):
    holder, waiting = start(queue, ORDER), start(queue, ORDER)
    settle()
    time_travel(HOUR / 2)

    claimed = runner.claim_due_runs(10)
    advanced = runner.advance_run(waiting.pk)
    process_due()

    assert (claimed, advanced) == ([], False)
    assert _states(holder, waiting) == [WORKS, QUEUED]
    assert FlowStepRun.objects.filter(run=waiting).exists() is False


def test_waiting_run_outlives_its_first_deadline(queue, start, settle, time_travel):
    """Only the holder is late."""
    holder, waiting = start(queue, ORDER), start(queue, ORDER)
    runner.advance_run(holder.pk)
    time_travel(HOUR + 1)

    process_due(limit=1)

    assert _states(holder, waiting) == [FAILED, READY]


def test_next_run_still_waits_if_the_end_is_rolled_back(queue, start):
    holder, waiting = start(queue, ORDER), start(queue, ORDER)
    claimed = runner._claim_run(holder.pk)

    with pytest.raises(ZeroDivisionError), transaction.atomic():
        finalize.end_run(claimed, claimed.claim_epoch, RunStatus.SUCCEEDED)
        assert _states(holder, waiting) == [ENDED, READY]
        raise ZeroDivisionError

    assert _states(holder, waiting) == [(RunStatus.RUNNING, KeyState.HOLDING), QUEUED]


def test_run_is_handed_to_a_worker_only_when_it_has_the_key(
    queue, start, settings, django_capture_on_commit_callbacks
):
    handed = []
    settings.RULE_ENGINE_DISPATCHER = lambda kind, pk: handed.append((kind, pk))
    with django_capture_on_commit_callbacks(execute=True):
        holder, waiting = start(queue, ORDER), start(queue, ORDER)
    assert handed == [("run", str(holder.pk))]
    claimed = runner._claim_run(holder.pk)

    with django_capture_on_commit_callbacks(execute=True):
        finalize.end_run(claimed, claimed.claim_epoch, RunStatus.SUCCEEDED)
        assert len(handed) == 1

    assert handed[1:] == [("run", str(waiting.pk))]


def _lock_order(queries):
    order = []
    for sql in (query["sql"] for query in queries):
        if sql.endswith("FOR UPDATE"):
            order.append("row of the run")
        elif "pg_advisory_xact_lock" in sql:
            order.append("key")
        elif sql.startswith("UPDATE") and RunStatus.PENDING in sql:
            order.append("next run")
    return order


def test_end_locks_the_run_then_the_key_then_changes_the_next_run(queue, start):
    holder, _ = start(queue, ORDER), start(queue, ORDER)
    claimed = runner._claim_run(holder.pk)

    with CaptureQueriesContext(connection) as queries:
        finalize.end_run(claimed, claimed.claim_epoch, RunStatus.SUCCEEDED)

    assert _lock_order(queries) == ["row of the run", "key", "next run"]


def test_repeated_request_gets_the_run_that_waits(queue, start):
    start(queue, ORDER)
    waiting = start(queue, ORDER, idempotency_key="request")

    assert start(queue, ORDER, idempotency_key="request").pk == waiting.pk
    assert FlowRun.objects.count() == 2


def test_flow_that_now_refuses_still_starts_what_waits(queue, start, settle, finish):
    holder, waiting = start(queue, ORDER), start(queue, ORDER)
    settle()
    publish(queue, keyed_flow("refuse"))

    with pytest.raises(KeyBusy):
        start(queue, ORDER)
    finish(holder)

    assert _states(holder, waiting) == [ENDED, WORKS]


# ------------------------------------------------------------------------------ real threads


@pytest.mark.django_db(transaction=True)
def test_a_hundred_starts_at_once_never_overlap(make_flow, start):
    visit = {"type": "action", "action": "test.visit"}
    flow = make_flow(
        keyed_flow(
            "queue",
            start="enter",
            steps={
                "enter": {**visit, "next": "leave"},
                "leave": {**visit, "next": "done"},
                "done": {"type": "end", "outcome": "ok"},
            },
        )
    )
    count, workers = 100, 8
    give_up = time.monotonic() + 240  # only a mistake takes this long

    def work():
        while time.monotonic() < give_up:
            process_due()
            if FlowRun.objects.filter(status=RunStatus.SUCCEEDED).count() == count:
                return

    jobs = [work] * workers + [lambda: start(flow, ORDER)] * count
    _in_threads(lambda job: job(), jobs, workers=19)

    saved = [str(pk) for pk in FlowRun.objects.order_by("created_at").values_list("pk", flat=True)]
    assert len(saved) == count
    assert actions.CALLS == [(step, pk) for pk in saved for step in ("enter", "leave")]
    assert set(FlowRun.objects.values_list("status", "key_state")) == {ENDED}


@pytest.mark.django_db(transaction=True)
def test_run_saved_while_the_holder_ends_never_waits_for_nobody(queue, start):
    def end(run):
        finalize.end_run(run, run.claim_epoch, RunStatus.SUCCEEDED)

    with crew(2) as at_once:
        for _ in range(200):
            holder = runner._claim_run(start(queue, ORDER).pk)

            _, second = at_once(lambda run=holder: end(run), lambda: start(queue, ORDER))

            assert _states(holder, second) == [ENDED, READY]
            end(runner._claim_run(second.pk))


# ----------------------------------------------------------------------- deadline and limits


def test_deadline_starts_when_the_run_gets_the_key(make_flow, start, settle, finish, time_travel):
    flow = make_flow(keyed_flow("queue", limits={"deadline_seconds": HOUR}))
    first, waiting = start(flow, ORDER), start(flow, ORDER)
    FlowRun.objects.filter(pk=first.pk).update(deadline_at=clock.now() + timedelta(days=1))
    settle()
    time_travel(3 * HOUR)

    finish(first)

    waiting.refresh_from_db()
    assert _states(waiting) == [WORKS]
    assert waiting.deadline_at == clock.now() + timedelta(seconds=HOUR)


def test_hundred_runs_wait_and_the_next_is_refused(client, queue, start):
    start(queue, ORDER)
    for _ in range(99):
        start(queue, ORDER)

    hundredth = _post(client, queue, {"input": ORDER})
    refused = _post(client, queue, {"input": ORDER})

    assert hundredth.status_code == 202
    assert refused.status_code == 409
    assert refused.json()["error"] == {
        "code": FlowErrorCode.KEY_QUEUE_FULL.value,
        "message": "Too many runs are waiting for this record.",
    }
    assert FlowRun.objects.filter(key_state=KeyState.WAITING).count() == 100
    assert FlowRun.objects.count() == 101


def test_limit_counts_only_runs_that_wait_for_the_same_record(queue, start, settings):
    settings.RULE_ENGINE_MAX_WAITING_RUNS_PER_KEY = 1
    for order in (ORDER, OTHER_ORDER):
        start(queue, order)
        start(queue, order)
        with pytest.raises(KeyQueueFull):
            start(queue, order)

    assert FlowRun.objects.count() == 4


def test_waiting_runs_do_not_fill_the_scope(queue, start, settle, settings):
    settings.RULE_ENGINE_MAX_PENDING_RUNS_PER_SCOPE = 5
    start(queue, ORDER)
    settle()
    for _ in range(5):
        start(queue, ORDER)
    assert FlowRun.objects.filter(status=RunStatus.QUEUED).count() == 5

    accepted = start(queue, OTHER_ORDER, mode="async")

    assert _states(accepted) == [READY]


def test_flow_that_queues_cannot_run_synchronously(client, make_flow):
    done = {"done": {"type": "end", "outcome": "ok"}}
    flow = make_flow(keyed_flow("queue", start="done", steps=done))

    response = _post(client, flow, {"input": ORDER, "mode": "sync"})

    assert response.status_code == 400
    assert response.json()["error"] == {
        "code": FlowErrorCode.INVALID_MODE.value,
        "message": "This flow waits, calls out or fans out and cannot run synchronously.",
    }
    assert FlowRun.objects.exists() is False


# ------------------------------------------------------------------------- only the newest


def _errors(*runs):
    rows = FlowRun.objects.in_bulk([run.pk for run in runs])
    return [(rows[run.pk].error_code, rows[run.pk].error_category) for run in runs]


SUPERSEDED = ("SUPERSEDED", "CONFLICT")
CANCELLED = ("RUN_CANCELLED", "CONFLICT")
NO_ERROR = ("", "")


def test_new_start_replaces_the_run_that_waits(
    latest, start, settle, finish, settings, django_capture_on_commit_callbacks
):
    told = []
    settings.RULE_ENGINE_EVENT_SINK = lambda name, pk: told.append((name, pk))
    first, second = start(latest, ORDER), start(latest, ORDER)
    elsewhere = [start(latest, OTHER_ORDER) for _ in range(2)]
    settle()

    with django_capture_on_commit_callbacks(execute=True):
        third = start(latest, ORDER)

    assert _states(first, second, third, *elsewhere) == [WORKS, FAILED, QUEUED, WORKS, QUEUED]
    assert _errors(first, second, third) == [NO_ERROR, SUPERSEDED, NO_ERROR]
    assert told == [(events.RUN_COMPLETED, str(second.pk))]
    second.refresh_from_db()
    assert (second.finished_at is None, second.key_position) == (False, None)
    assert FlowStepRun.objects.filter(run=second).exists() is False

    finish(first)
    assert _states(first, second, third) == [ENDED, FAILED, WORKS]


def test_flow_that_now_keeps_the_newest_replaces_all_that_wait(queue, start, settle):
    holder, *waiting = [start(queue, ORDER) for _ in range(3)]
    settle()
    publish(queue, keyed_flow("latest"))

    newest = start(queue, ORDER)

    assert _states(holder, *waiting, newest) == [WORKS, FAILED, FAILED, QUEUED]


def test_repeated_request_replaces_nothing(latest, start):
    start(latest, ORDER)
    waiting = start(latest, ORDER, idempotency_key="request")

    assert start(latest, ORDER, idempotency_key="request").pk == waiting.pk
    assert _states(waiting) == [QUEUED]


@pytest.mark.django_db(transaction=True)
def test_only_the_last_of_many_starts_waits(latest, start, finish):
    def attempt(_):
        start(latest, ORDER)
        return FlowRun.objects.filter(key_state=KeyState.WAITING).count()

    waiting = _in_threads(attempt, range(30), workers=19)

    assert set(waiting) <= {0, 1}
    first, *replaced, last = FlowRun.objects.order_by("created_at")
    assert _states(first, *replaced, last) == [READY, *[FAILED] * 28, QUEUED]
    assert set(_errors(*replaced)) == {SUPERSEDED}
    process_due()
    finish(first)
    assert _states(first, last) == [ENDED, WORKS]


# ---------------------------------------------------------------- cancel and signal in the queue


def test_cancelled_waiting_run_ends_at_once(client, connector, make_flow, start, settle, finish):
    flow = make_flow(keyed_flow("queue"))
    holder, cancelled, waiting = [start(flow, ORDER) for _ in range(3)]
    settle()

    response = client.post(
        f"/flows/runs/{cancelled.pk}/cancel/",
        data=json.dumps({"reason": "customer withdrew"}),
        content_type="application/json",
        headers={"Authorization": "Bearer operator"},
    )

    assert response.status_code == 202
    body = response.json()["run"]
    assert (body["status"], body["key_state"], body["error_code"], body["cancel_requested"]) == (
        *FAILED,
        "RUN_CANCELLED",
        True,
    )
    assert _states(holder, cancelled, waiting) == [WORKS, FAILED, QUEUED]
    assert _errors(cancelled) == [CANCELLED]
    assert FlowStepRun.objects.filter(run=cancelled).exists() is False
    event = FlowControlEvent.objects.get()
    assert (event.run_id, event.actor_id, event.reason, event.status_before) == (
        cancelled.pk,
        OPERATOR.id,
        "customer withdrew",
        RunStatus.QUEUED,
    )
    finish(holder)
    assert _states(holder, cancelled, waiting) == [ENDED, FAILED, WORKS]


def test_waiting_run_cannot_be_cancelled_twice(queue, start, scope):
    start(queue, ORDER)
    waiting = start(queue, ORDER)
    service.cancel_run(scope, waiting.pk, principal=OPERATOR)

    with pytest.raises(NotCancellable, match="^The run has finished.$"):
        service.cancel_run(scope, waiting.pk, principal=OPERATOR)

    assert FlowControlEvent.objects.count() == 1


@pytest.mark.parametrize(
    ("_case", "scope_of_caller", "permitted", "error"),
    [
        ("other_scope", "other", True, FlowNotFound),
        ("no_permission", "acme", False, PermissionDenied),
    ],
)
def test_refused_cancel_leaves_the_waiting_run(
    queue, start, principal, _case, scope_of_caller, permitted, error
):
    start(queue, ORDER)
    waiting = start(queue, ORDER)

    with pytest.raises(error):
        service.cancel_run(
            scope_of_caller, waiting.pk, principal=OPERATOR if permitted else principal
        )

    assert _states(waiting) == [QUEUED]
    assert FlowControlEvent.objects.exists() is False


@pytest.mark.django_db(transaction=True)
def test_cancel_of_a_run_that_gets_the_key_meanwhile(queue, start, scope, monkeypatch):
    """The cancel found it waiting. Then the holder ended, before the cancel had the key. The
    cancel must let go of the key, because it now needs the row of a run that holds it."""
    holder = runner._claim_run(start(queue, ORDER).pk)
    waiting = start(queue, ORDER)
    real = concurrency.lock_key

    def lock_key(*args):
        monkeypatch.setattr(concurrency, "lock_key", real)
        with crew(1) as at_once:
            at_once(lambda: finalize.end_run(holder, holder.claim_epoch, RunStatus.SUCCEEDED))
        real(*args)

    monkeypatch.setattr(concurrency, "lock_key", lock_key)

    with transaction.atomic():
        run = service.cancel_run(scope, waiting.pk, principal=OPERATOR)
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT count(*) FROM pg_locks "
                "WHERE locktype = 'advisory' AND pid = pg_backend_pid()"
            )
            assert cursor.fetchone() == (0,)

    assert (run.status, run.key_state, run.cancel_requested) == (*READY, True)
    assert FlowControlEvent.objects.get().status_before == RunStatus.PENDING
    process_due()
    assert _states(holder, waiting) == [ENDED, FAILED]


def test_signal_waits_with_the_run(queue, start, settle, finish, scope, principal):
    holder, waiting = start(queue, ORDER), start(queue, ORDER)
    settle()

    service.send_signal(scope, waiting.pk, "go", {}, principal=principal)
    settle()

    signal = FlowSignal.objects.get()
    assert (signal.run_id, signal.consumed_at) == (waiting.pk, None)
    assert _states(holder, waiting) == [WORKS, QUEUED]
    finish(holder)
    assert _states(holder, waiting) == [ENDED, ENDED]
    assert FlowSignal.objects.filter(run=waiting, consumed_at__isnull=False).count() == 1


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("setting", ["queue", "latest"])
def test_finish_cancel_and_start_together_never_deadlock(make_flow, start, settle, scope, setting):
    flow = make_flow(keyed_flow(setting))

    def patient():
        with connection.cursor() as cursor:
            cursor.execute("SET lock_timeout = '5s'")

    def end(run):
        finalize.end_run(run, run.claim_epoch, RunStatus.SUCCEEDED)

    def cancel(run):
        try:
            service.cancel_run(scope, run.pk, principal=OPERATOR)
        except NotCancellable:
            return "replaced"
        return "cancelled"

    with crew(3) as at_once:
        at_once(*[patient] * 3)
        for _ in range(200):
            first = runner._claim_run(start(flow, ORDER).pk)
            second = start(flow, ORDER)

            _, answer, third = at_once(
                lambda run=first: end(run),
                lambda run=second: cancel(run),
                lambda: start(flow, ORDER),
            )

            open_runs = FlowRun.objects.exclude(key_state=KeyState.NONE)
            states = sorted(open_runs.values_list("key_state", flat=True))
            assert states in ([KeyState.HOLDING], [KeyState.HOLDING, KeyState.WAITING])
            settle()  # a cancelled run that got the key ends, and the third one starts
            assert _states(first, second, third) == [ENDED, FAILED, WORKS]
            assert _errors(second) == [CANCELLED if answer == "cancelled" else SUPERSEDED]
            end(FlowRun.objects.get(pk=third.pk))


# --------------------------------------------------------------------------- periodic check


@pytest.fixture
def orphans(queue, start, settle):
    """Two runs that wait for a key that nobody has."""
    holder, *waiting = [start(queue, ORDER) for _ in range(3)]
    settle()
    FlowRun.objects.filter(pk=holder.pk).update(key_state=KeyState.NONE)
    return waiting


def test_periodic_check_starts_the_oldest_waiting_run_once(orphans):
    process_due()
    process_due()

    assert _states(*orphans) == [WORKS, QUEUED]
    assert [FlowRun.objects.get(pk=run.pk).claim_epoch for run in orphans] == [1, 0]


def test_periodic_check_finds_every_forgotten_key(queue, start, settle, make_flow, monkeypatch):
    """Of several flows and records. The ones with a holder keep waiting."""
    other = make_flow(keyed_flow("queue"))
    pairs = [
        (start(flow, {"order_id": order}), start(flow, {"order_id": order}))
        for flow in (queue, other)
        for order in ("1", "2", "3")
    ]
    settle()
    forgotten = [pairs[place] for place in (0, 2, 4)]
    for holder, _ in forgotten:
        FlowRun.objects.filter(pk=holder.pk).update(key_state=KeyState.NONE)
    monkeypatch.setattr(concurrency, "FORGOTTEN_KEYS_PER_SWEEP", 2)

    concurrency.start_forgotten_runs()
    started = [_states(waiting) for _, waiting in forgotten].count([READY])
    concurrency.start_forgotten_runs()

    assert started == 2
    assert [_states(waiting) for _, waiting in forgotten] == [[READY]] * 3
    assert [_states(pairs[place][1]) for place in (1, 3, 5)] == [[QUEUED]] * 3


def test_run_that_cannot_be_read_does_not_stop_the_sweeper(orphans, make_flow, start, caplog):
    FlowVersion.objects.filter(pk=orphans[0].version_id).update(definition={})
    other = start(make_flow(keyed_flow("queue")), {"order_id": "other"})

    process_due()

    assert _states(*orphans, other) == [QUEUED, QUEUED, WORKS]
    flow = orphans[0].flow_id
    assert f"The next run of flow {flow} cannot start: bad definition" in caplog.messages


def test_start_does_not_overtake_runs_that_wait_for_nobody(orphans, queue, start):
    newest = start(queue, ORDER)

    assert _states(*orphans, newest) == [READY, QUEUED, QUEUED]


def test_two_checks_at_once_start_one_run(orphans, monkeypatch):
    """The other one is faster: it starts a run after this one has found the key."""
    real = concurrency._try_lock_key

    def try_lock_key(*args):
        monkeypatch.setattr(concurrency, "_try_lock_key", real)
        concurrency.start_forgotten_runs()
        return real(*args)

    monkeypatch.setattr(concurrency, "_try_lock_key", try_lock_key)

    concurrency.start_forgotten_runs()

    assert _states(*orphans) == [READY, QUEUED]


@pytest.mark.django_db(transaction=True)
def test_periodic_check_does_not_wait_for_a_locked_key(orphans, scope):
    """Whoever has it is about to change it. The next check looks again."""
    run = orphans[0]

    def check():
        with connection.cursor() as cursor:
            cursor.execute("SET lock_timeout = '1s'")
        process_due()

    with transaction.atomic():
        concurrency.lock_key(scope, run.flow_id, run.correlation_key)
        with crew(1) as at_once:
            at_once(check)

    assert _states(*orphans) == [QUEUED, QUEUED]
    process_due()
    assert _states(*orphans) == [WORKS, QUEUED]


# ------------------------------------------------------------------ runs that need attention

REFUSED = json_response(422, {})
LEFT = (RunStatus.FAILED, KeyState.HOLDING)
CLEAN_UP_DONE = "cleaned up by hand"


def _needs_attention(ending="after_no_return"):
    """The answers that make the next run of ``_order_flow`` end so that a person must look."""
    answers = {
        "undo_refused": {"ship": REFUSED, "undo": REFUSED},
        "after_no_return": {"receipt": REFUSED},
        "uncertain_no_return": {"ship": HttpTimeout("x"), "ask": json_response(503, {})},
    }[ending]
    FakeSender.default = json_response(200, {})
    FakeSender.routes = {f"/api/{name}": deque([answer]) for name, answer in answers.items()}


def _order_flow(setting):
    """Charge the card, ship (final), send a receipt."""
    post = {"type": "request", "connector": "shop", "kind": "rest", "method": "POST"}
    undo = {**post, "path": "/api/undo", "retry": {"max_attempts": 1}}
    final = {"confirm": {"path": "/api/ask"}, "no_return": True}
    return keyed_flow(
        setting,
        start="charge",
        steps={
            "charge": {**post, "path": "/api/charge", "compensate": undo, "next": "ship"},
            "ship": {**post, "path": "/api/ship", **final, "next": "receipt"},
            "receipt": {**post, "path": "/api/receipt", "idempotent": True, "next": "done"},
            "done": {"type": "end", "outcome": "ok"},
        },
    )


@pytest.fixture
def left(connector, make_flow, start, settle):
    """A run of a new flow that ended and needs attention. Runs after it succeed."""

    def go(setting="queue", ending="after_no_return", **kwargs):
        flow = make_flow(_order_flow(setting))
        _needs_attention(ending)
        run = start(flow, ORDER, **kwargs)
        settle()
        run.refresh_from_db()
        assert run.needs_attention is True
        return run

    return go


def _release(client, run, token="operator", reason=CLEAN_UP_DONE):
    return client.post(
        f"/flows/runs/{run.pk}/release-key/",
        data=json.dumps({"reason": reason}),
        content_type="application/json",
        headers={"Authorization": f"Bearer {token}"},
    )


@pytest.mark.parametrize(
    ("ending", "status"),
    [
        ("undo_refused", RunStatus.COMPENSATION_FAILED),
        ("after_no_return", RunStatus.FAILED),
        ("uncertain_no_return", RunStatus.FAILED),
    ],
)
def test_run_that_needs_attention_keeps_its_key(
    connector, make_flow, start, settle, ending, status
):
    flow = make_flow(_order_flow("queue"))
    _needs_attention(ending)
    holder, waiting = start(flow, ORDER), start(flow, ORDER)

    settle()
    process_due()

    assert FlowRun.objects.get(pk=holder.pk).needs_attention is True
    assert _states(holder, waiting) == [(status, KeyState.HOLDING), QUEUED]
    assert FlowStepRun.objects.filter(run=waiting).exists() is False


def test_start_is_refused_until_the_key_is_released(left, start, scope):
    run = left("refuse")
    with pytest.raises(KeyBusy, match="^Another run is working on this record.$"):
        start(run.flow, ORDER)
    assert FlowRun.objects.get().pk == run.pk

    service.release_key(scope, run.pk, principal=OPERATOR)

    assert _states(run, start(run.flow, ORDER)) == [FAILED, READY]


def test_starts_queue_up_behind_a_run_that_needs_attention(left, start, settings):
    settings.RULE_ENGINE_MAX_WAITING_RUNS_PER_KEY = 2
    run = left("queue")

    waiting = [start(run.flow, ORDER) for _ in range(2)]
    with pytest.raises(KeyQueueFull):
        start(run.flow, ORDER)

    assert _states(run, *waiting) == [LEFT, QUEUED, QUEUED]
    assert FlowRun.objects.count() == 3


def test_newest_start_waits_behind_a_run_that_needs_attention(left, start):
    run = left("latest")

    replaced, newest = start(run.flow, ORDER), start(run.flow, ORDER)

    assert _states(run, replaced, newest) == [LEFT, FAILED, QUEUED]
    assert _errors(replaced) == [SUPERSEDED]


def test_cancel_does_not_release_the_key(left, start, scope):
    run = left()
    waiting = start(run.flow, ORDER)

    with pytest.raises(NotCancellable, match="^The run has finished.$"):
        service.cancel_run(scope, run.pk, principal=OPERATOR)

    assert _states(run, waiting) == [LEFT, QUEUED]
    assert FlowControlEvent.objects.exists() is False


@pytest.mark.parametrize(
    ("_case", "token", "scope_hook", "status", "code"),
    [
        ("nobody", "unknown", "acme_scope", 401, FlowErrorCode.UNAUTHENTICATED),
        ("author", "staff", "acme_scope", 403, FlowErrorCode.FORBIDDEN),
        ("starter", "viewer", "acme_scope", 403, FlowErrorCode.FORBIDDEN),
        ("operator", "operator", "acme_scope", 200, None),
        ("operator_of_another_scope", "operator", "other_scope", 404, FlowErrorCode.NOT_FOUND),
    ],
)
def test_only_an_operator_of_the_scope_releases_a_key(
    client, left, start, settings, _case, token, scope_hook, status, code
):
    settings.RULE_ENGINE_SCOPE_RESOLVER = f"tests.hooks.{scope_hook}"
    run = left(principal=VIEWER)
    waiting = start(run.flow, ORDER)

    response = _release(client, run, token)

    assert response.status_code == status
    if code is None:
        body = response.json()["run"]
        assert (body["id"], body["status"], body["key_state"]) == (str(run.pk), *FAILED)
        assert body["needs_attention"] is True
        assert _states(run, waiting) == [FAILED, READY]
        event = FlowControlEvent.objects.get()
        assert (event.run_id, event.action) == (run.pk, ControlAction.RELEASE_KEY)
        assert (event.actor_kind, event.actor_id) == (OPERATOR.kind, OPERATOR.id)
        assert (event.reason, event.status_before) == (CLEAN_UP_DONE, RunStatus.FAILED)
        assert event.trace_id == run.trace_id
    else:
        assert set(response.json()) == {"error"}
        assert response.json()["error"]["code"] == code.value
        assert _states(run, waiting) == [LEFT, QUEUED]
        assert FlowControlEvent.objects.exists() is False


def test_next_run_is_handed_to_a_worker_after_the_release_is_saved(
    left, start, scope, settings, django_capture_on_commit_callbacks
):
    run = left()
    waiting = start(run.flow, ORDER)
    handed = []
    settings.RULE_ENGINE_DISPATCHER = lambda kind, pk: handed.append((kind, pk))

    with django_capture_on_commit_callbacks(execute=True):
        service.release_key(scope, run.pk, principal=OPERATOR)
        assert handed == []

    assert handed == [("run", str(waiting.pk))]


def test_second_release_changes_nothing(client, left, start, settle):
    run = left()
    waiting = [start(run.flow, ORDER) for _ in range(2)]

    answers = [_release(client, run), _release(client, run)]

    assert [answer.status_code for answer in answers] == [200, 200]
    assert answers[0].json() == answers[1].json()
    assert _states(run, *waiting) == [FAILED, READY, QUEUED]
    assert FlowControlEvent.objects.count() == 1
    settle()
    assert _states(run, *waiting) == [FAILED, ENDED, ENDED]


@pytest.mark.django_db(transaction=True)
def test_two_releases_at_once_start_one_run(client, left, start, settle):
    with crew(2) as at_once:
        for _ in range(20):
            run = left()
            waiting = [start(run.flow, ORDER) for _ in range(2)]

            answers = at_once(*[lambda run=run: _release(client, run).status_code] * 2)

            assert answers == [200, 200]
            assert _states(run, *waiting) == [FAILED, READY, QUEUED]
            assert FlowControlEvent.objects.filter(run_id=run.pk).count() == 1
            settle()  # or these runs would take the answers of the next round
            assert _states(run, *waiting) == [FAILED, ENDED, ENDED]


def test_key_of_a_run_that_has_not_finished_is_not_released(client, queue, start, settle):
    working, waiting = start(queue, ORDER), start(queue, ORDER)
    settle()

    for run in (working, waiting):
        response = _release(client, run)

        assert response.status_code == 409
        assert response.json()["error"] == {
            "code": FlowErrorCode.KEY_NOT_RELEASABLE.value,
            "message": "The run has not finished.",
        }
    assert _states(working, waiting) == [WORKS, QUEUED]
    assert FlowControlEvent.objects.exists() is False


def test_key_of_a_run_that_is_being_undone_is_not_released(
    connector, make_flow, start, settle, scope
):
    FakeSender.routes = {
        "/api/ship": deque([REFUSED]),
        "/api/undo": deque([json_response(503, {})]),
    }
    run = start(make_flow(_order_flow("queue")), ORDER)
    settle()

    with pytest.raises(KeyNotReleasable, match="^The run has not finished.$"):
        service.release_key(scope, run.pk, principal=OPERATOR)

    assert _states(run) == [(RunStatus.COMPENSATING, KeyState.HOLDING)]
    assert FlowControlEvent.objects.exists() is False


def test_release_after_a_normal_end_leaves_the_next_holder_alone(
    queue, start, settle, finish, scope
):
    ended, holder, waiting = [start(queue, ORDER) for _ in range(3)]
    settle()
    finish(ended)

    service.release_key(scope, ended.pk, principal=OPERATOR)

    assert _states(ended, holder, waiting) == [ENDED, WORKS, QUEUED]
    assert FlowControlEvent.objects.exists() is False


def test_key_can_be_released_after_the_mark_was_removed(left, start, scope):
    """The admin can change ``needs_attention``. That alone gives nothing to the next run."""
    run = left()
    waiting = start(run.flow, ORDER)
    FlowRun.objects.filter(pk=run.pk).update(needs_attention=False)
    process_due()
    assert _states(run, waiting) == [LEFT, QUEUED]

    service.release_key(scope, run.pk, principal=OPERATOR)

    assert _states(run, waiting) == [FAILED, READY]


def test_release_locks_the_run_then_the_key_then_changes_the_next_run(left, start, scope):
    run = left()
    start(run.flow, ORDER)

    with CaptureQueriesContext(connection) as queries:
        service.release_key(scope, run.pk, principal=OPERATOR)

    assert _lock_order(queries) == ["row of the run", "key", "next run"]


# ------------------------------------------------------------------------------- migration


def test_index_is_built_without_blocking_the_flows(db):
    out = StringIO()
    call_command("sqlmigrate", "rule_engine", "0016_waiting_runs_by_key", stdout=out)
    lines = [line for line in out.getvalue().splitlines() if line and not line.startswith("--")]

    assert lines == [
        "DROP INDEX CONCURRENTLY IF EXISTS flowrun_key_waiting;",
        "CREATE INDEX CONCURRENTLY flowrun_key_waiting ON rule_engine_flowrun "
        "(flow_id, correlation_key, key_position) WHERE key_state = 'WAITING';",
    ]
