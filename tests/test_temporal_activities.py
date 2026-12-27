"""The activities of the Temporal runtime, called as a worker calls them (TMP-04, AD-5, AD-6,
AD-10, AD-35).

``test_attempts.py`` covers what one attempt of a step does. These tests are about what an
activity adds around it: whose run it is, what was already done, and what it tells the workflow."""

import base64
import logging
from contextlib import contextmanager
from datetime import timedelta

import pytest
from django.db import OperationalError, connection
from django.test.utils import CaptureQueriesContext
from temporalio import activity
from temporalio.exceptions import ApplicationError

from flow_common import clock
from flow_core.domain.semantics import trail as trails
from flow_core.models import (
    FlowAudit,
    FlowOutbox,
    FlowRun,
    FlowSecret,
    FlowSignal,
    ReceiptState,
    RunStatus,
    RuntimeOutage,
    StepKind,
    StepReceipt,
)
from flow_temporal import activities, messages
from flow_temporal.messages import (
    Call,
    ConsumedSignal,
    FinalizeCall,
    ResolveCall,
    StepCall,
    StepFailure,
    StepResult,
    StepStatus,
    UndoCall,
    UndoStatus,
    WaitCall,
    WaitKind,
)

from . import actions
from .fakes import FakeSender, json_response
from .flows import keyed_flow

OWNER = "execution-1"
SECRET_INPUT = "4111-secret-input"


def _write(**extra):
    return {"type": "action", "action": "test.write", "next": "done", **extra}


def _charge(**extra):
    return {
        "type": "request",
        "connector": "shop",
        "kind": "rest",
        "method": "POST",
        "path": "/api/charge",
        "save": {"charge_id": "$.response.body.id"},
        "next": "done",
        **extra,
    }


MESSAGE = {"type": "publish", "topic": "orders.events", "next": "done"}
WAIT = {"type": "await_signal", "signal": "go", "next": "done"}


@pytest.fixture
def run_of(make_remote_flow, start):
    """A run of a flow with the step ``work``, which the workflow ``OWNER`` has begun."""

    def make(step, *, begin=True):
        definition = {
            "input": {"fields": [{"name": "card", "type": "string"}]},
            "start": "work",
            "steps": {"work": step, "done": {"type": "end", "outcome": "ok"}},
        }
        run = start(make_remote_flow(definition), {"card": SECRET_INPUT}, mode="async")
        if begin:
            activities.begin_run(_call(run))
        return FlowRun.objects.get(pk=run.pk)

    return make


def _call(run, *, scope=None, owner=OWNER):
    return Call(run_id=str(run.pk), scope=scope or run.scope, owner=owner)


def _step(run, *, attempt=1, scope=None, owner=OWNER, **extra):
    return StepCall(
        run_id=str(run.pk),
        scope=scope or run.scope,
        owner=owner,
        step="work",
        attempt=attempt,
        vars={},
        deadline_at=run.deadline_at,
        **extra,
    )


def _not_owned(call):
    with pytest.raises(ApplicationError) as caught:
        call()
    assert caught.value.type == messages.NOT_OWNED
    assert caught.value.non_retryable is True
    return caught.value


def _abandoned():
    return StepResult(
        status=StepStatus.FAILED, failure=StepFailure(code="RUN_ABANDONED", category="INTERNAL")
    )


def _finalize(run, **extra):
    values = {"status": RunStatus.SUCCEEDED, "outcome": "ok", "trail": _trail()}
    return FinalizeCall(run_id=str(run.pk), scope=run.scope, owner=OWNER, **{**values, **extra})


def _trail(*steps):
    found = steps or (trails.Step(step="work", status="SUCCEEDED", next_step="done"),)
    return base64.b64encode(trails.encode(trails.Trail(steps=found))).decode()


def _crashes(call):
    """The worker died, as far as the workflow can tell. Temporal tries again."""
    with pytest.raises(ApplicationError) as caught:
        call()
    assert (caught.value.type, caught.value.non_retryable) == (messages.ACTIVITY_FAILED, False)
    return caught.value


def _written():
    return FlowSecret.objects.filter(ciphertext="x").count()


# ------------------------------------------------------------------------ names and ownership


def test_there_are_nine_activities_with_the_names_of_the_spine():
    names = {activity._Definition.must_from_callable(function).name for function in activities.ALL}

    assert names == {
        "begin_run",
        "run_action",
        "send_request",
        "queue_message",
        "spawn_child",
        "finalize_run",
        "run_compensation",
        "resolve_step",
        "check_wait",
    }


def test_begin_run_takes_the_run_for_its_workflow_once(run_of):
    run = run_of(_write(), begin=False)

    activities.begin_run(_call(run))
    activities.begin_run(_call(run))

    run.refresh_from_db()
    assert (run.status, run.runtime_run_id) == (RunStatus.RUNNING, OWNER)
    _not_owned(lambda: activities.begin_run(_call(run, owner="execution-2")))
    assert FlowRun.objects.get(pk=run.pk).runtime_run_id == OWNER


def test_begin_run_of_an_ended_run_is_refused(run_of):
    run = run_of(_write(), begin=False)
    FlowRun.objects.filter(pk=run.pk).update(status=RunStatus.FAILED)

    _not_owned(lambda: activities.begin_run(_call(run)))

    assert FlowRun.objects.get(pk=run.pk).runtime_run_id == ""


@pytest.mark.parametrize(
    ("_case", "changes"),
    [("other_scope", {"scope": "other"}), ("other_workflow", {"owner": "execution-2"})],
)
def test_step_of_a_run_that_is_not_the_callers_writes_nothing(run_of, _case, changes):
    run = run_of(_write())

    _not_owned(lambda: activities.run_action(_step(run, **changes)))

    assert _written() == 0
    assert StepReceipt.objects.exists() is False


def test_scope_is_bound_around_each_call_and_left_after_an_error(run_of, settings):
    run = run_of(_write())
    seen = []

    @contextmanager
    def bound(scope):
        seen.append(("enter", scope))
        try:
            yield
        finally:
            seen.append(("leave", scope))

    settings.RULE_ENGINE_SCOPE_CONTEXT = bound

    activities.run_action(_step(run))
    _not_owned(lambda: activities.run_action(_step(run, owner="execution-2")))

    assert seen == [("enter", run.scope), ("leave", run.scope)] * 2


# ------------------------------------------------------------------- effects in the database


def test_action_commits_a_receipt_and_a_repeat_returns_it(run_of):
    run = run_of(_write(save={"name": "$.response.name"}))

    first = activities.run_action(_step(run))
    again = activities.run_action(_step(run))

    assert first == StepResult(status=StepStatus.SUCCEEDED, saved={"name": "work"}, build="unknown")
    assert again == first
    assert _written() == 1
    receipt = StepReceipt.objects.get()
    assert (receipt.kind, receipt.attempt, receipt.state) == (
        StepKind.FORWARD,
        1,
        ReceiptState.DONE,
    )


def test_next_attempt_of_the_flow_runs_the_action_again(run_of):
    run = run_of(_write(action="test.visit"))

    first = activities.run_action(_step(run))
    second = activities.run_action(_step(run, attempt=2))

    assert first.status == second.status == StepStatus.SUCCEEDED
    assert actions.CALLS == [("work", str(run.pk))] * 2


def test_failed_action_leaves_nothing_and_is_a_result(run_of):
    run = run_of(_write(action="test.protected"))

    result = activities.run_action(_step(run))

    assert result.status == StepStatus.FAILED
    assert result.failure == StepFailure(code="ACTION_FORBIDDEN", category="FORBIDDEN")
    assert StepReceipt.objects.exists() is False


def test_late_action_after_the_end_of_the_run_changes_nothing(run_of):
    run = run_of(_write())
    activities.finalize_run(_finalize(run))

    _not_owned(lambda: activities.run_action(_step(run)))

    assert _written() == 0


def test_resolve_step_blocks_a_late_action(run_of):
    run = run_of(_write())

    resolved = activities.resolve_step(ResolveCall(**_step(run).model_dump()))
    late = activities.run_action(_step(run))

    assert resolved == late == _abandoned()
    assert _written() == 0
    assert StepReceipt.objects.get().state == ReceiptState.ABANDONED


def test_resolve_step_gives_the_result_of_an_action_that_was_done(run_of):
    run = run_of(_write(save={"name": "$.response.name"}))
    activities.run_action(_step(run))

    resolved = activities.resolve_step(ResolveCall(**_step(run).model_dump()))

    assert resolved == StepResult(
        status=StepStatus.SUCCEEDED, saved={"name": "work"}, build="unknown"
    )


def test_message_is_queued_once(run_of):
    run = run_of(MESSAGE)

    first = activities.queue_message(_step(run))
    again = activities.queue_message(_step(run))

    assert first.status == again.status == StepStatus.SUCCEEDED
    assert FlowOutbox.objects.count() == 1


def test_detached_step_starts_one_child(run_of, remote):
    run = run_of(_write(detach=True))

    activities.spawn_child(_step(run))
    activities.spawn_child(_step(run))

    child = FlowRun.objects.get(parent_run=run)
    assert (child.detached_step, child.runtime) == ("work", run.runtime)


# ------------------------------------------------------------------------------- a request


def test_unsafe_request_is_never_sent_twice(run_of, connector, die):
    run = run_of(_charge())
    die(reached=True)

    _crashes(lambda: activities.send_request(_step(run)))
    retried = activities.send_request(_step(run))

    assert len(FakeSender.calls) == 1
    assert retried.status == StepStatus.FAILED
    assert retried.failure.code == "REQUEST_OUTCOME_UNKNOWN"
    assert retried.uncertain is True


def test_answered_request_gives_its_saved_answer_again(run_of, connector):
    run = run_of(_charge())
    FakeSender.push(json_response(201, {"id": 81}))

    first = activities.send_request(_step(run))
    again = activities.send_request(_step(run))

    assert first.saved == again.saved == {"charge_id": 81}
    assert len(FakeSender.calls) == 1


def test_resolve_step_marks_a_request_without_answer_uncertain(run_of, connector, die):
    run = run_of(_charge())
    die(reached=True)
    _crashes(lambda: activities.send_request(_step(run)))

    resolved = activities.resolve_step(ResolveCall(**_step(run).model_dump()))

    assert resolved.failure.code == "REQUEST_OUTCOME_UNKNOWN"
    assert resolved.uncertain is True
    assert StepReceipt.objects.get().state == ReceiptState.UNKNOWN


# ------------------------------------------------------------------------------ the principal


@pytest.mark.parametrize("step", [_write(), MESSAGE, _write(detach=True)])
def test_revoked_principal_stops_every_forward_effect(run_of, connector, settings, step):
    run = run_of(step)
    settings.RULE_ENGINE_PRINCIPAL_LOADER = lambda kind, id: None  # noqa: A006
    function = {"action": activities.run_action, "publish": activities.queue_message}
    if step.get("detach"):
        function["action"] = activities.spawn_child

    result = function[step["type"]](_step(run))

    assert result.failure == StepFailure(code="PRINCIPAL_REVOKED", category="FORBIDDEN")
    assert _written() == FlowOutbox.objects.count() == 0
    assert FlowRun.objects.filter(parent_run=run).exists() is False


def test_revoked_principal_stops_a_request(run_of, connector, settings):
    run = run_of(_charge())
    settings.RULE_ENGINE_PRINCIPAL_LOADER = lambda kind, id: None  # noqa: A006

    result = activities.send_request(_step(run))

    assert result.failure.code == "PRINCIPAL_REVOKED"
    assert FakeSender.calls == []


def test_undo_does_not_ask_for_the_principal_and_is_done_once(run_of, settings):
    run = run_of(_write(compensate={"type": "action", "action": "test.unwrite"}))
    settings.RULE_ENGINE_PRINCIPAL_LOADER = lambda kind, id: None  # noqa: A006
    call = UndoCall(**_step(run).model_dump())

    first = activities.run_compensation(call)
    again = activities.run_compensation(call)

    assert first.status == again.status == UndoStatus.SUCCEEDED
    assert first.kind == StepKind.COMPENSATION
    assert StepReceipt.objects.get().kind == StepKind.COMPENSATION


# -------------------------------------------------------------------------------- the end


def test_finalize_ends_the_run_once_and_tells_the_host_at_least_once(
    run_of, settings, django_capture_on_commit_callbacks
):
    run = run_of(WAIT)
    signal = FlowSignal.objects.create(run=run, name="go", dedupe_key="a")
    StepReceipt.objects.create(run=run, step_key="work", state=ReceiptState.DONE)
    events = []
    settings.RULE_ENGINE_EVENT_SINK = lambda name, pk: events.append((name, pk))
    at = clock.now()
    call = _finalize(run, consumed_signals=(ConsumedSignal(id=signal.pk, at=at),))

    with django_capture_on_commit_callbacks(execute=True):
        activities.finalize_run(call)
    with django_capture_on_commit_callbacks(execute=True):
        activities.finalize_run(call)

    run.refresh_from_db()
    assert (run.status, run.outcome, run.vars) == (RunStatus.SUCCEEDED, "ok", {})
    assert FlowSignal.objects.get().consumed_at == at
    assert StepReceipt.objects.exists() is False
    assert FlowAudit.objects.filter(run_id=run.pk).count() == 1
    assert events == [("run.completed", str(run.pk))] * 2


def test_finalize_writes_the_failure(run_of):
    run = run_of(_write())

    activities.finalize_run(
        _finalize(
            run,
            status=RunStatus.FAILED,
            outcome="",
            failure=StepFailure(code="ACTION_FORBIDDEN", category="FORBIDDEN"),
            failed_step="work",
            needs_attention=True,
        )
    )

    run.refresh_from_db()
    assert (run.error_code, run.error_category, run.failed_step, run.needs_attention) == (
        "ACTION_FORBIDDEN",
        "FORBIDDEN",
        "work",
        True,
    )


def test_finalize_refuses_a_status_that_is_not_final(run_of):
    run = run_of(_write())

    with pytest.raises(ApplicationError) as caught:
        activities.finalize_run(_finalize(run, status=RunStatus.RUNNING))

    assert caught.value.non_retryable is True
    assert FlowRun.objects.get(pk=run.pk).status == RunStatus.RUNNING


def test_finalize_exports_a_span_for_each_step(
    run_of, settings, django_capture_on_commit_callbacks
):
    run = run_of(_write())
    FlowRun.objects.filter(pk=run.pk).update(trace_id="4bf92f3577b34da6a3ce929d0e0e4736")
    spans = []
    settings.RULE_ENGINE_TRACE_EXPORTER = spans.append
    trail = _trail(
        trails.Step(step="work", status="FAILED", error_code="X", retry_delay_ms=10),
        trails.Step(step="work", status="SUCCEEDED", attempt=2, at_ms=50, duration_ms=7),
    )

    with django_capture_on_commit_callbacks(execute=True):
        activities.finalize_run(_finalize(run, trail=trail))

    steps = [(span["step"], span["attempt"], span["status"]) for span in spans if span["step"]]
    assert steps == [("work", 1, "FAILED"), ("work", 2, "SUCCEEDED")]


# ------------------------------------------------------------------------------- check_wait


def _wait(run, *, kind=WaitKind.SIGNAL, since=None, until=None, **extra):
    now = clock.now()
    return WaitCall(
        run_id=str(run.pk),
        scope=run.scope,
        owner=OWNER,
        kind=kind,
        since=since or now - timedelta(hours=1),
        until=until or now,
        **({"signal": "go"} if kind == WaitKind.SIGNAL else {}) | extra,
    )


def test_cancel_wins_over_a_signal(run_of):
    run = run_of(WAIT)
    FlowSignal.objects.create(run=run, name="go", dedupe_key="a")
    FlowRun.objects.filter(pk=run.pk).update(cancel_requested=True)

    assert activities.check_wait(_wait(run)).cancelled is True


def test_only_a_signal_saved_in_time_and_not_seen_counts(run_of, all_clocks):
    run = run_of(WAIT)
    seen = FlowSignal.objects.create(run=run, name="go", dedupe_key="seen")
    FlowSignal.objects.create(run=run, name="other", dedupe_key="b")
    in_time = FlowSignal.objects.create(run=run, name="go", dedupe_key="c", payload={"ok": 1})
    until = clock.now()
    all_clocks(1)
    FlowSignal.objects.create(run=run, name="go", dedupe_key="late")

    result = activities.check_wait(
        _wait(run, until=until + timedelta(microseconds=1), seen_signals=(seen.pk,))
    )

    assert (result.signal.id, result.signal.payload) == (in_time.pk, {"ok": 1})
    assert activities.check_wait(_wait(run, until=until - timedelta(seconds=1))).signal is None


@pytest.mark.parametrize("kind", [WaitKind.JOIN, WaitKind.DEADLINE])
def test_outage_extends_a_limit_by_the_time_it_lasted(run_of, kind):
    run = run_of(_write())
    now = clock.now()
    RuntimeOutage.objects.create(
        runtime=run.runtime,
        started_at=now - timedelta(minutes=30),
        ended_at=now - timedelta(minutes=20),
    )
    RuntimeOutage.objects.create(runtime="temporal:other", started_at=now - timedelta(minutes=50))

    result = activities.check_wait(_wait(run, kind=kind, until=now))
    repeated = activities.check_wait(
        _wait(run, kind=kind, until=result.until, extended_seconds=600, credited_seconds=600)
    )

    assert result.until == now + timedelta(minutes=10)
    assert repeated.until is None


def test_outages_extend_limits_by_24_hours_at_most(run_of):
    run = run_of(_write())
    now = clock.now()
    RuntimeOutage.objects.create(runtime=run.runtime, started_at=now - timedelta(hours=30))

    result = activities.check_wait(
        _wait(
            run,
            kind=WaitKind.DEADLINE,
            since=now - timedelta(hours=40),
            until=now,
            extended_seconds=3600,
        )
    )

    assert result.until == now + timedelta(hours=23)


def test_a_signal_wait_is_not_extended(run_of):
    run = run_of(WAIT)
    now = clock.now()
    RuntimeOutage.objects.create(runtime=run.runtime, started_at=now - timedelta(minutes=30))

    assert activities.check_wait(_wait(run, until=now)) == messages.WaitResult()


# ---------------------------------------------------------------------------- the database


def test_database_unavailable_is_retried_and_tells_nothing(run_of, monkeypatch, caplog):
    run = run_of(_write())

    def down(*args, **kwargs):
        raise OperationalError(f"connection to server failed: {SECRET_INPUT}")

    monkeypatch.setattr(activities, "_run", down)
    caplog.set_level(logging.DEBUG)

    with pytest.raises(ApplicationError) as caught:
        activities.run_action(_step(run))

    assert caught.value.type == messages.DATABASE_UNAVAILABLE
    assert caught.value.non_retryable is False
    assert caught.value.__cause__ is None
    assert SECRET_INPUT not in str(caught.value)
    assert SECRET_INPUT not in caplog.text


def test_refusal_names_no_value_of_the_run(run_of):
    run = run_of(_write())

    error = _not_owned(lambda: activities.run_action(_step(run, owner="execution-2")))

    assert SECRET_INPUT not in str(error)
    assert error.__cause__ is None


def test_later_limit_gets_its_own_outage_after_an_earlier_extension(run_of):
    run = run_of(_write())
    now = clock.now()
    RuntimeOutage.objects.create(
        runtime=run.runtime,
        started_at=now - timedelta(minutes=10),
        ended_at=now - timedelta(minutes=5),
    )

    result = activities.check_wait(
        _wait(
            run,
            kind=WaitKind.JOIN,
            since=now - timedelta(minutes=15),
            until=now,
            extended_seconds=3600,
        )
    )

    assert result.until == now + timedelta(minutes=5)


# ----------------------------------------------------------------------- late and parallel


def test_late_answer_after_resolve_step_keeps_the_settled_receipt(run_of, connector, on_send):
    """The worker of the request was given up while its request was under way (R10)."""
    run = run_of(_charge())
    resolved = []

    def resolve_meanwhile(send):
        resolved.append(activities.resolve_step(ResolveCall(**_step(run).model_dump())))
        return send()

    on_send(resolve_meanwhile)
    FakeSender.push(json_response(201, {"id": 81}))

    late = activities.send_request(_step(run))

    assert resolved[0].failure.code == "REQUEST_OUTCOME_UNKNOWN"
    assert late == _abandoned()
    assert StepReceipt.objects.get().state == ReceiptState.UNKNOWN


def test_resolve_step_blocks_a_late_undo_by_an_action(run_of):
    run = run_of(_write(compensate={"type": "action", "action": "test.unwrite"}))
    call = UndoCall(**_step(run).model_dump())

    activities.resolve_step(ResolveCall(**_step(run).model_dump(), kind=StepKind.COMPENSATION))
    late = activities.run_compensation(call)

    assert (late.status, late.failure.code) == (UndoStatus.FAILED, "RUN_ABANDONED")
    assert actions.CALLS == []


def test_repeated_undo_gives_what_the_first_gave(run_of):
    run = run_of(_write(compensate={"type": "action", "action": "test.unwrite"}))
    call = UndoCall(**_step(run).model_dump())

    first = activities.run_compensation(call)
    again = activities.run_compensation(call)

    assert (first.starts_over, again.starts_over) == (True, True)
    assert actions.CALLS == [("unwrite", "work")]


@pytest.mark.parametrize(
    ("_case", "function", "make_call", "mode"),
    [
        ("effect", "run_action", _step, "FOR SHARE"),
        (
            "resolve",
            "resolve_step",
            lambda run: ResolveCall(**_step(run).model_dump()),
            "FOR UPDATE",
        ),
        ("end", "finalize_run", _finalize, "FOR UPDATE"),
    ],
)
def test_the_run_is_locked_while_its_receipt_or_end_is_written(
    run_of, _case, function, make_call, mode
):
    run = run_of(_write())

    with CaptureQueriesContext(connection) as queries:
        getattr(activities, function)(make_call(run))

    locks = [
        query["sql"]
        for query in queries
        if "rule_engine_flowrun" in query["sql"] and " FOR " in query["sql"]
    ]
    assert locks and mode in locks[0]


def test_finalize_frees_the_key_and_tells_the_host_before_the_spans(
    make_remote_flow, start, settings, django_capture_on_commit_callbacks
):
    flow = make_remote_flow(keyed_flow("queue"))
    first = start(flow, {"order_id": "o-1"}, mode="async")
    second = start(flow, {"order_id": "o-1"}, mode="async")
    activities.begin_run(_call(first))
    FlowRun.objects.filter(pk=first.pk).update(trace_id="4bf92f3577b34da6a3ce929d0e0e4736")
    heard = []
    settings.RULE_ENGINE_EVENT_SINK = lambda name, pk: heard.append(name)
    settings.RULE_ENGINE_TRACE_EXPORTER = lambda span: heard.append(span["step"] or "run")
    assert FlowRun.objects.get(pk=second.pk).status == RunStatus.QUEUED

    with django_capture_on_commit_callbacks(execute=True):
        activities.finalize_run(_finalize(FlowRun.objects.get(pk=first.pk), trail=_trail()))

    assert FlowRun.objects.get(pk=first.pk).key_state == ""
    assert FlowRun.objects.get(pk=second.pk).status != RunStatus.QUEUED
    assert heard == ["run.completed", "run", "work"]


# -------------------------------------------------------------------------- errors and threads


def test_any_other_error_is_retried_and_tells_nothing(run_of, monkeypatch, caplog):
    run = run_of(_write())

    def broken(attempt, step):
        raise RuntimeError(f"duplicate key value ({SECRET_INPUT})")

    monkeypatch.setattr(activities.attempts, "run_action", broken)

    error = _crashes(lambda: activities.run_action(_step(run)))

    assert SECRET_INPUT not in str(error)
    assert (error.__cause__, error.__suppress_context__) == (None, True)
    assert SECRET_INPUT not in caplog.text
    assert _written() == 0


def test_a_trail_that_cannot_be_read_is_refused_for_good(run_of):
    run = run_of(_write())

    with pytest.raises(ApplicationError) as caught:
        activities.finalize_run(_finalize(run, trail="not base64!"))

    assert (caught.value.type, caught.value.non_retryable) == (messages.INVALID_CALL, True)


@pytest.mark.django_db(transaction=True)
def test_connections_are_cleaned_up_before_and_after_each_call(run_of, monkeypatch):
    run = run_of(_write())
    cleaned = []
    monkeypatch.setattr(activities, "close_old_connections", lambda: cleaned.append(1))

    activities.run_action(_step(run))
    _not_owned(lambda: activities.run_action(_step(run, owner="execution-2")))

    assert len(cleaned) == 4


@pytest.mark.django_db(transaction=True)
def test_failed_cleanup_does_not_fail_the_call(run_of, monkeypatch):
    run = run_of(_write())

    def broken():
        raise OperationalError("server closed the connection")

    monkeypatch.setattr(activities, "close_old_connections", broken)

    assert activities.run_action(_step(run)).status == StepStatus.SUCCEEDED
