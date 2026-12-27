"""A run is written down first and then given to its runtime (TMP-01, AD-1, AD-2, AD-4)."""

import logging
import re
import threading
from datetime import timedelta

import pytest
from django.apps import apps
from django.contrib.auth.models import User
from django.core.exceptions import ImproperlyConfigured
from django.db import connection, transaction
from django.test.utils import CaptureQueriesContext

from flow_common import clock, conf
from flow_common.errors import InvalidInput, InvalidSignal, NotCancellable, Overloaded, PublishError
from flow_common.hashing import canonical_hash
from flow_core.audit import seal as audit
from flow_core.domain.schema.definition import parse_definition
from flow_core.execution import finalize, no_return, runtime, service, undo
from flow_core.execution.delivery import Delivery, Message, deliver
from flow_core.execution.receipts import ReceiptKey
from flow_core.models import (
    ControlAction,
    Flow,
    FlowChangeAction,
    FlowChangeEvent,
    FlowControlEvent,
    FlowRun,
    FlowSignal,
    FlowVersion,
    KeyState,
    ReceiptState,
    RunStatus,
    StepKind,
    StepReceipt,
)
from flow_legacy import runner
from flow_legacy.scheduler import process_due

from .flows import NOT_UNDONE, keyed_flow
from .hooks import OPERATOR
from .runtimes import REMOTE, FakeRuntime
from .second_person import publish
from .threads import crew

SECRET = "marker-4711"
END = {"type": "end", "outcome": "ok"}
WRITE = {"type": "action", "action": "test.write"}
SIMPLE = {"start": "done", "steps": {"done": END}}
SIGNALLED = {
    "input": {"fields": [{"name": "note", "type": "string", "required": False}]},
    "start": "wait",
    "steps": {"wait": {"type": "await_signal", "signal": "go", "next": "done"}, "done": END},
}
ORDER = {"order_id": "7"}
DISPATCHED = []

committed = pytest.mark.django_db(transaction=True)


def dispatcher(kind, pk):
    DISPATCHED.append((kind, pk))


@pytest.fixture
def dispatched(settings):
    DISPATCHED.clear()
    settings.RULE_ENGINE_DISPATCHER = "tests.test_runtime.dispatcher"
    return DISPATCHED


@pytest.fixture
def signal(scope, principal):
    def send(run, **kwargs):
        return service.send_signal(scope, run.pk, "go", {}, principal=principal, **kwargs)

    return send


@pytest.fixture
def cancel(scope):
    return lambda run: service.cancel_run(scope, run.pk, principal=OPERATOR, reason="wrong order")


def _acknowledged(row, field="runtime_ack_at"):
    return type(row).objects.values_list(field, flat=True).get(pk=row.pk)


# ----------------------------------------------------------------------- telling the runtime


@committed
def test_start_is_told_once_after_the_commit(
    make_remote_flow, start, remote, dispatched, time_travel
):
    flow = make_remote_flow(SIGNALLED)

    with transaction.atomic():
        run = start(flow)
        before_the_commit = list(remote.calls)

    assert before_the_commit == []
    assert remote.calls == [("start", run.pk)]
    stored = FlowRun.objects.get()
    assert (stored.pk, stored.runtime, stored.status) == (run.pk, REMOTE, RunStatus.PENDING)
    assert stored.runtime_ack_at == clock.now()
    assert (stored.runtime_run_id, stored.cancel_ack_at) == ("", None)
    assert dispatched == []


@committed
def test_start_that_is_rolled_back_is_not_told(make_remote_flow, start, remote):
    flow = make_remote_flow(SIGNALLED)

    with transaction.atomic():
        start(flow)
        transaction.set_rollback(True)

    assert remote.calls == []
    assert FlowRun.objects.exists() is False


@committed
def test_repeated_start_is_told_once(make_remote_flow, start, remote):
    flow = make_remote_flow(SIGNALLED)

    first, second = [start(flow, idempotency_key="request") for _ in range(2)]

    assert first.pk == second.pk
    assert remote.calls == [("start", first.pk)]


@committed
def test_signal_is_told_after_the_commit(
    make_remote_flow, start, signal, remote, dispatched, time_travel
):
    run = start(make_remote_flow(SIGNALLED))
    remote.calls.clear()

    with transaction.atomic():
        sent = signal(run)
        before_the_commit = list(remote.calls)

    assert before_the_commit == []
    assert remote.calls == [("signal", sent.pk)]
    assert _acknowledged(sent) == clock.now()
    assert dispatched == []


@committed
def test_signal_to_a_finished_run_is_refused_and_not_told(make_remote_flow, start, signal, remote):
    run = start(make_remote_flow(SIGNALLED))
    FlowRun.objects.filter(pk=run.pk).update(status=RunStatus.SUCCEEDED)
    remote.calls.clear()

    with pytest.raises(InvalidSignal, match="^The run has finished.$"):
        signal(run)

    assert remote.calls == []
    assert FlowSignal.objects.exists() is False


@committed
@pytest.mark.parametrize("status", [RunStatus.PENDING, RunStatus.RUNNING])
def test_cancel_is_recorded_and_told(
    make_remote_flow, start, cancel, remote, dispatched, time_travel, status
):
    run = start(make_remote_flow(SIGNALLED))
    FlowRun.objects.filter(pk=run.pk).update(status=status)
    remote.calls.clear()

    with transaction.atomic():
        cancel(run)
        before_the_commit = list(remote.calls)

    assert before_the_commit == []
    assert remote.calls == [("cancel", run.pk)]
    run.refresh_from_db()
    assert (run.status, run.cancel_requested, run.resume_at) == (status, True, None)
    assert run.cancel_ack_at == clock.now()
    event = FlowControlEvent.objects.get()
    assert (event.run_id, event.action, event.actor_id, event.status_before, event.reason) == (
        run.pk,
        ControlAction.CANCEL,
        OPERATOR.id,
        status,
        "wrong order",
    )
    assert dispatched == []


FINAL_STEP = {
    "start": "ship",
    "steps": {
        "ship": {**WRITE, "no_return": True, "next": "wait"},
        "wait": {"type": "await_signal", "signal": "go", "next": "done"},
        "done": END,
    },
}


@committed
@pytest.mark.parametrize(
    ("kind", "state", "is_final"),
    [
        (StepKind.FORWARD, ReceiptState.DONE, True),
        (StepKind.FORWARD, ReceiptState.SENT, True),
        (StepKind.FORWARD, ReceiptState.UNKNOWN, True),
        (StepKind.FORWARD, ReceiptState.VOID, False),
        (StepKind.FORWARD, ReceiptState.ABANDONED, False),
        (StepKind.COMPENSATION, ReceiptState.DONE, False),
    ],
)
def test_receipt_of_the_final_step_decides_whether_a_run_can_be_cancelled(
    make_remote_flow, start, cancel, remote, kind, state, is_final
):
    run = start(make_remote_flow(FINAL_STEP))
    FlowRun.objects.filter(pk=run.pk).update(status=RunStatus.RUNNING)
    StepReceipt.objects.create(run=run, step_key="ship", kind=kind, state=state)
    remote.calls.clear()

    if is_final:
        with pytest.raises(NotCancellable, match="^The run has passed its point of no return.$"):
            cancel(run)
    else:
        cancel(run)

    run.refresh_from_db()
    assert run.cancel_requested is not is_final
    assert remote.calls == ([] if is_final else [("cancel", run.pk)])
    assert FlowControlEvent.objects.count() == (0 if is_final else 1)


# --------------------------------------------------------------- a runtime that does not take it

FAILURES = [
    (runtime.RuntimeUnavailable("no answer"), Delivery.UNAVAILABLE, logging.WARNING, "no answer"),
    (runtime.RunClosed("ended"), Delivery.CLOSED, None, None),
    (
        runtime.RuntimeMisconfigured("bad certificate"),
        Delivery.MISCONFIGURED,
        logging.ERROR,
        "bad certificate",
    ),
    (ValueError(SECRET), Delivery.FAILED, logging.ERROR, "ValueError"),
]


@committed
@pytest.mark.parametrize(("error", "came_of_it", "level", "reason"), FAILURES)
@pytest.mark.parametrize("message", list(Message), ids=lambda message: message.name)
def test_error_of_the_runtime_leaves_the_row_and_the_caller_gets_the_normal_answer(
    make_remote_flow,
    start,
    signal,
    cancel,
    remote,
    caplog,
    message,
    error,
    came_of_it,
    level,
    reason,
):
    flow = make_remote_flow(SIGNALLED)
    known = start(flow)
    remote.calls.clear()
    remote.error = error
    tell = {
        Message.START: lambda: start(flow, {"note": SECRET}),
        Message.SIGNAL: lambda: signal(known),
        Message.CANCEL: lambda: cancel(known),
    }[message]
    column = message.value.acknowledged

    row = tell()

    method = message.value.method
    assert remote.calls == [(method, row.pk)]
    assert _acknowledged(row, column) is None
    run = row.run if message is Message.SIGNAL else row
    expected = (
        []
        if level is None
        else [(level, f"Runtime {REMOTE} did not take the {method} of run {run.pk}: {reason}")]
    )
    assert [(record.levelno, record.getMessage()) for record in caplog.records] == expected
    assert SECRET not in caplog.text

    # What the sweeper does.
    assert deliver(message, row) is came_of_it
    assert _acknowledged(row, column) is None
    remote.error = None
    assert deliver(message, row) is Delivery.ACKNOWLEDGED
    assert _acknowledged(row, column) is not None
    assert remote.calls == [(method, row.pk)] * 3


@committed
def test_repeated_delivery_keeps_the_first_acknowledgement(
    make_remote_flow, start, remote, time_travel
):
    run = start(make_remote_flow(SIGNALLED))
    first = clock.now()
    time_travel(60)

    assert deliver(Message.START, run) is Delivery.ACKNOWLEDGED

    assert _acknowledged(run) == first


@committed
def test_run_starts_although_its_runtime_is_not_configured_any_more(
    make_remote_flow, start, settings, monkeypatch
):
    flow = make_remote_flow(SIGNALLED)
    settings.RULE_ENGINE_RUNTIMES = {}
    monkeypatch.setattr(runtime, "_remote", {})

    run = start(flow)

    assert (run.status, run.runtime, _acknowledged(run)) == (RunStatus.PENDING, REMOTE, None)
    assert deliver(Message.START, run) is Delivery.MISCONFIGURED


@committed
def test_caller_gets_the_run_if_the_acknowledgement_cannot_be_saved(
    make_remote_flow, start, monkeypatch
):
    flow = make_remote_flow(SIGNALLED)

    monkeypatch.setattr("flow_core.execution.delivery.clock", BrokenClock)

    run = start(flow)

    assert FlowRun.objects.get().pk == run.pk
    assert _acknowledged(run) is None


class BrokenClock:
    @staticmethod
    def now():
        raise RuntimeError("no time")


# ------------------------------------------------------------------------- runs that wait


def _end(run):
    run.refresh_from_db()
    finalize.end_run(run, run.claim_epoch, RunStatus.SUCCEEDED)


@committed
def test_run_that_gets_its_key_is_told_then_with_a_new_time_limit(
    make_remote_flow, start, remote, dispatched, time_travel
):
    flow = make_remote_flow(keyed_flow("queue"))
    first, second = start(flow, ORDER), start(flow, ORDER)
    assert (second.status, second.key_state) == (RunStatus.QUEUED, KeyState.WAITING)
    assert remote.calls == [("start", first.pk)]
    given = {}
    original = remote.start

    def look(run):
        given.update(status=run.status, key_state=run.key_state, deadline_at=run.deadline_at)
        original(run)

    remote.start = look
    time_travel(100)

    with transaction.atomic():
        _end(first)
        before_the_commit = list(remote.calls)

    assert before_the_commit == [("start", first.pk)]
    assert remote.calls == [("start", first.pk), ("start", second.pk)]
    deadline = clock.now() + timedelta(seconds=conf.get("DEFAULT_DEADLINE_SECONDS"))
    assert given == {
        "status": RunStatus.PENDING,
        "key_state": KeyState.HOLDING,
        "deadline_at": deadline,
    }
    second.refresh_from_db()
    assert (second.runtime_ack_at, second.deadline_at) == (clock.now(), deadline)
    assert dispatched == []


@committed
def test_signal_to_a_run_that_waits_for_its_key_is_held_back(
    make_remote_flow, start, signal, remote
):
    """The runtime would start a run of which it gets a signal, before its turn."""
    flow = make_remote_flow(keyed_flow("queue"))
    first, second = start(flow, ORDER), start(flow, ORDER)

    sent = signal(second)

    assert remote.calls == [("start", first.pk)]
    assert _acknowledged(sent) is None
    assert deliver(Message.SIGNAL, sent) is Delivery.HELD
    _end(first)
    assert deliver(Message.SIGNAL, FlowSignal.objects.get()) is Delivery.ACKNOWLEDGED
    assert remote.calls[1:] == [("start", second.pk), ("signal", sent.pk)]


@committed
def test_signal_is_sent_if_the_run_got_its_key_meanwhile(make_remote_flow, start, signal, remote):
    """The sender read the run before that and still takes it for a waiting one."""
    flow = make_remote_flow(keyed_flow("queue"))
    first, second = start(flow, ORDER), start(flow, ORDER)
    sent = signal(second)
    assert sent.run.status == RunStatus.QUEUED
    _end(first)

    assert deliver(Message.SIGNAL, sent) is Delivery.ACKNOWLEDGED

    assert remote.calls[-1] == ("signal", sent.pk)


@committed
def test_cancel_of_a_run_that_waits_for_its_key_ends_it_here(
    make_remote_flow, start, cancel, remote
):
    flow = make_remote_flow(keyed_flow("queue"))
    first, second = start(flow, ORDER), start(flow, ORDER)

    cancelled = cancel(second)

    assert (cancelled.status, cancelled.error_code) == (RunStatus.FAILED, "RUN_CANCELLED")
    assert remote.calls == [("start", first.pk)]


# ------------------------------------------------------------------ which runtime a run gets


@committed
@pytest.mark.parametrize("mode", ["auto", "sync"])
def test_inline_run_stays_on_postgres(make_remote_flow, start, remote, mode):
    run = start(make_remote_flow(SIMPLE), mode=mode)

    assert (run.status, run.runtime) == (RunStatus.SUCCEEDED, conf.POSTGRES_RUNTIME)
    assert remote.calls == []


@committed
def test_same_flow_started_asynchronously_goes_to_its_runtime(make_remote_flow, start, remote):
    run = start(make_remote_flow(SIMPLE), mode="async")

    assert (run.status, run.runtime) == (RunStatus.PENDING, REMOTE)
    assert remote.calls == [("start", run.pk)]


@committed
def test_open_run_stays_where_it_is_when_the_flow_moves(make_flow, start, signal, settle, remote):
    flow = make_flow(SIGNALLED)
    run = start(flow)
    settle()
    service.save_settings(flow, runtime=REMOTE)

    signal(run)
    settle()

    run.refresh_from_db()
    assert (run.status, run.runtime) == (RunStatus.SUCCEEDED, conf.POSTGRES_RUNTIME)
    assert remote.calls == []


def _detaching():
    return {
        "start": "ship",
        "steps": {"ship": {**WRITE, **NOT_UNDONE, "detach": True, "next": "done"}, "done": END},
    }


@pytest.mark.parametrize(
    ("of_parent", "of_flow"), [(conf.POSTGRES_RUNTIME, REMOTE), (REMOTE, conf.POSTGRES_RUNTIME)]
)
def test_detached_child_has_the_runtime_of_its_parent(make_flow, start, remote, of_parent, of_flow):
    flow = make_flow(_detaching())
    parent = start(flow, mode="async")
    (claimed,) = runner.claim_due_runs(1)
    service.save_settings(flow, runtime=of_flow)
    claimed.runtime = of_parent

    runner.run_claimed(claimed)

    assert FlowRun.objects.get(parent_run=parent).runtime == of_parent


# --------------------------------------------------------------------- what the runner takes

DUE = [
    ("new", {"status": RunStatus.PENDING}),
    ("woken", {"status": RunStatus.WAITING, "resume_at": -1}),
    ("joined", {"status": RunStatus.FORKED, "resume_at": -1}),
    ("undoing", {"status": RunStatus.COMPENSATING, "resume_at": -1}),
    ("out_of_time", {"status": RunStatus.WAITING, "deadline_at": -1}),
    ("lost", {"status": RunStatus.RUNNING, "heartbeat_at": -1000}),
    ("lost_while_undoing", {"status": RunStatus.COMPENSATING, "heartbeat_at": -1000}),
]


@pytest.mark.parametrize(("_case", "state"), DUE)
def test_runner_never_takes_a_run_of_another_runtime(make_flow, start, _case, state):
    flow = make_flow(SIGNALLED)
    ours, theirs = start(flow), start(flow)
    now = clock.now()
    values = {
        name: now + timedelta(seconds=value) if name.endswith("_at") else value
        for name, value in state.items()
    }
    FlowRun.objects.update(**values)
    FlowRun.objects.filter(pk=theirs.pk).update(runtime=REMOTE)
    before = FlowRun.objects.values().get(pk=theirs.pk)

    assert FlowRun.objects.filter(runner.run_due_q(now)).get().pk == ours.pk
    assert runner.advance_run(theirs.pk) is False
    assert [run.pk for run in runner.claim_due_runs(5)] == [ours.pk]
    assert process_due() == 0
    assert FlowRun.objects.values().get(pk=theirs.pk) == before


def test_claim_reads_only_indexes_without_runs_of_other_runtimes(db):
    due = FlowRun.objects.filter(runner.run_due_q(clock.now())).values("pk")
    with connection.cursor() as cursor:
        cursor.execute("SET LOCAL enable_seqscan = off")

    indexes = set(re.findall(r"flowrun_\w+", due.explain().replace("rule_engine_flowrun", "")))

    assert indexes == {"flowrun_postgres_resume", "flowrun_postgres_heartbeat"}


# ---------------------------------------------------------------------------- the resolver


@pytest.fixture
def configure(settings, monkeypatch):
    def use(entry):
        settings.RULE_ENGINE_RUNTIMES = {REMOTE: entry}
        monkeypatch.setattr(runtime, "_remote", {})

    return use


def counted(name, options):
    """Takes a moment, so that the other threads ask before it is there."""
    CREATED.append(name)
    threading.Event().wait(0.2)
    return FakeRuntime(name, options)


def broken(name, options):
    raise ValueError(options["TLS_KEY"])


def misconfigured(name, options):
    raise runtime.RuntimeMisconfigured("There is no codec key.")


CREATED = []


def test_class_gets_the_name_and_the_options_once(configure):
    CREATED.clear()
    configure({"CLASS": "tests.test_runtime.counted", "TLS_KEY": "a", "NAMESPACE": "flows"})

    with crew(8) as at_once:
        found = at_once(*[lambda: runtime.get(REMOTE)] * 8)

    assert CREATED == [REMOTE]
    assert {id(item) for item in found} == {id(runtime.get(REMOTE))}
    assert (found[0].name, found[0].options) == (REMOTE, {"TLS_KEY": "a", "NAMESPACE": "flows"})


def test_postgres_is_always_there(settings):
    settings.RULE_ENGINE_RUNTIMES = {}

    assert runtime.get(conf.POSTGRES_RUNTIME) is runtime.POSTGRES


@pytest.mark.parametrize(
    ("name", "path", "message"),
    [
        ("temporal:us-1", "tests.runtimes.FakeRuntime", "There is no runtime temporal:us-1."),
        ("", "tests.runtimes.FakeRuntime", "There is no runtime ."),
        (REMOTE, "tests.absent.Runtime", f"The runtime {REMOTE} cannot be set up ({{}})."),
        (REMOTE, "tests.test_runtime.broken", f"The runtime {REMOTE} cannot be set up ({{}})."),
        (REMOTE, "tests.test_runtime.misconfigured", "There is no codec key."),
    ],
)
def test_runtime_that_cannot_be_used_is_misconfigured(configure, name, path, message):
    configure({"CLASS": path, "TLS_KEY": SECRET})
    kind = "ModuleNotFoundError" if "absent" in path else "ValueError"

    with pytest.raises(runtime.RuntimeMisconfigured) as error:
        runtime.get(name)

    assert str(error.value) == message.format(kind)


BAD_NAME = (
    "RULE_ENGINE_RUNTIMES: {!r} must be temporal:<cluster>, where the cluster has only a-z, 0-9 and"
    " -, with at most 64 characters in all."
)
ENTRY = {"CLASS": "tests.runtimes.FakeRuntime"}


@pytest.mark.parametrize(
    ("value", "message"),
    [
        ([], "RULE_ENGINE_RUNTIMES must be a dict."),
        (
            {"postgres": ENTRY},
            "RULE_ENGINE_RUNTIMES cannot have postgres, which is always there.",
        ),
        *[
            ({name: ENTRY}, BAD_NAME.format(name))
            for name in ("temporal", "temporal:", "temporal:EU", "temporal:eu\n", "other:eu", 7)
        ],
        ({"temporal:" + "a" * 56: ENTRY}, BAD_NAME.format("temporal:" + "a" * 56)),
        (
            {REMOTE: {}},
            f"RULE_ENGINE_RUNTIMES: {REMOTE} needs a CLASS, the dotted path of its class.",
        ),
        (
            {REMOTE: "a.B"},
            f"RULE_ENGINE_RUNTIMES: {REMOTE} needs a CLASS, the dotted path of its class.",
        ),
    ],
)
def test_process_does_not_start_with_a_bad_setting(settings, value, message):
    settings.RULE_ENGINE_RUNTIMES = value

    with pytest.raises(ImproperlyConfigured) as error:
        apps.get_app_config("rule_engine").ready()

    assert str(error.value) == message


def test_process_starts_with_the_longest_name(settings):
    settings.RULE_ENGINE_RUNTIMES = {"temporal:" + "a" * 55: ENTRY}

    apps.get_app_config("rule_engine").ready()


# --------------------------------------------------------------------- choosing the runtime

REASONS = ["steps.a: 1,200 activities are too many.", "steps.b: 60 seconds are too long."]


def _hash_of_the_previous_release(flow):
    names = ("name", "description", "enabled", "run_permission")
    return canonical_hash({name: getattr(flow, name) for name in names})


def test_choice_of_a_runtime_is_in_the_change_history(make_flow, remote, principal):
    flow = make_flow(SIMPLE)
    old = _hash_of_the_previous_release(flow)
    FlowChangeEvent.objects.all().delete()

    service.save_settings(flow, runtime=REMOTE, principal=principal, reason="more room")
    service.save_settings(flow, runtime=conf.POSTGRES_RUNTIME, principal=principal)

    there, back = FlowChangeEvent.objects.order_by("pk")
    assert (there.action, there.actor_id, there.reason) == (
        FlowChangeAction.SETTINGS,
        principal.id,
        "more room",
    )
    assert there.hash_before == old != there.hash_after
    assert (back.hash_before, back.hash_after) == (there.hash_after, old)
    assert Flow.objects.get().runtime == conf.POSTGRES_RUNTIME


def _nothing_changed(flow, events):
    assert Flow.objects.get().runtime == conf.POSTGRES_RUNTIME
    assert FlowChangeEvent.objects.count() == events


@pytest.mark.parametrize("name", ["temporal:us-1", "Postgres", ""])
@pytest.mark.parametrize("is_live", [True, False])
def test_unknown_runtime_is_refused(make_flow, remote, scope, name, is_live):
    flow = make_flow(SIMPLE) if is_live else service.create_flow(scope, "empty")
    events = FlowChangeEvent.objects.count()

    with pytest.raises(InvalidInput) as error:
        service.save_settings(flow, name="Order", runtime=name)

    assert error.value.errors == [{"field": "runtime", "message": f"There is no runtime {name}."}]
    _nothing_changed(flow, events)
    assert Flow.objects.get().name == ""


def test_flow_that_the_runtime_cannot_run_is_refused_with_every_reason(make_flow, remote):
    flow = make_flow(SIMPLE)
    events = FlowChangeEvent.objects.count()
    remote.reasons = REASONS

    with pytest.raises(InvalidInput) as error:
        service.save_settings(flow, runtime=REMOTE)

    assert error.value.errors == [{"field": "runtime", "message": reason} for reason in REASONS]
    _nothing_changed(flow, events)


def test_other_settings_can_change_although_the_runtime_refuses_the_flow(make_remote_flow, remote):
    flow = make_remote_flow(SIMPLE)
    remote.reasons = REASONS

    service.save_settings(flow, name="Order", runtime=REMOTE)

    assert Flow.objects.values_list("name", "runtime").get() == ("Order", REMOTE)


def test_version_that_the_runtime_cannot_run_does_not_go_live(make_remote_flow, remote):
    flow = make_remote_flow(SIMPLE)
    live = flow.active_version_id
    remote.reasons = REASONS

    with pytest.raises(PublishError) as error:
        publish(flow, SIGNALLED)

    assert error.value.errors == REASONS
    assert Flow.objects.get().active_version_id == live
    assert FlowVersion.objects.get(number=2).published_at is None
    assert FlowChangeEvent.objects.filter(action=FlowChangeAction.PUBLISH).count() == 1


def test_version_goes_live_on_a_runtime_that_can_run_it(make_remote_flow):
    flow = make_remote_flow(SIMPLE)

    version = publish(flow, SIGNALLED)

    assert Flow.objects.get().active_version_id == version.pk


# ------------------------------------------------------------------------------ the admin


@pytest.fixture
def admin(client, db):
    client.force_login(User.objects.create_superuser("root"))
    return client


def test_admin_sets_the_runtime(admin, make_flow, remote):
    flow = make_flow(SIMPLE)

    response = admin.post(
        f"/admin/rule_engine/flow/{flow.pk}/change/",
        {"enabled": "on", "run_permission": flow.run_permission, "runtime": REMOTE},
    )

    assert response.status_code == 302
    assert Flow.objects.get().runtime == REMOTE
    assert FlowChangeEvent.objects.latest("pk").action == FlowChangeAction.SETTINGS


def test_admin_says_why_a_runtime_is_refused(admin, make_flow, remote):
    flow = make_flow(SIMPLE)
    remote.reasons = REASONS

    response = admin.post(
        f"/admin/rule_engine/flow/{flow.pk}/change/",
        {"enabled": "on", "run_permission": flow.run_permission, "runtime": REMOTE},
    )

    assert response.context["adminform"].form.errors == {"runtime": REASONS}
    assert Flow.objects.get().runtime == conf.POSTGRES_RUNTIME


def test_admin_can_take_a_flow_off_a_runtime_that_is_gone(admin, make_remote_flow, settings):
    flow = make_remote_flow(SIMPLE)
    settings.RULE_ENGINE_RUNTIMES = {}

    page = admin.get(f"/admin/rule_engine/flow/{flow.pk}/change/")

    assert page.context["adminform"].form.initial["runtime"] == REMOTE


def test_admin_offers_no_runtime_for_a_new_flow(admin, remote):
    form = admin.get("/admin/rule_engine/flow/add/").context["adminform"].form

    assert "runtime" not in form.fields


# ------------------------------------------------------------------------------ admission

ANSWERS = {}


def admission(scope):
    return ANSWERS[scope]


@pytest.fixture
def host_admits(settings, scope):
    def answer(value):
        settings.RULE_ENGINE_ADMISSION = "tests.test_runtime.admission"
        settings.RULE_ENGINE_MAX_PENDING_RUNS_PER_SCOPE = 1
        ANSWERS[scope] = value

    return answer


def test_host_refuses_a_start(host_admits, make_flow, start, client):
    flow = make_flow(SIGNALLED)
    host_admits(7)

    with pytest.raises(Overloaded, match="^Too many runs were started. Try again later.$") as error:
        start(flow)
    response = client.post(
        f"/flows/flows/{flow.slug}/runs/",
        "{}",
        content_type="application/json",
        headers={"Authorization": "Bearer viewer"},
    )

    assert error.value.retry_after == 7
    assert (response.status_code, response["Retry-After"]) == (429, "7")
    assert response.json()["error"]["code"] == "OVERLOADED"
    assert FlowRun.objects.exists() is False


def test_host_takes_the_place_of_the_built_in_limit(host_admits, make_flow, start):
    flow = make_flow(SIGNALLED)
    host_admits(None)

    runs = [start(flow) for _ in range(3)]

    assert FlowRun.objects.filter(status=RunStatus.PENDING).count() == len(runs)


def test_host_is_not_asked_about_a_repeat_or_an_inline_run(host_admits, make_flow, start):
    flow = make_flow(SIGNALLED)
    first = start(flow, idempotency_key="request")
    host_admits(7)

    assert start(flow, idempotency_key="request").pk == first.pk
    assert start(make_flow(SIMPLE)).status == RunStatus.SUCCEEDED


# ----------------------------------------------------------------- receipts of another runtime


@pytest.fixture
def ending(make_flow, start):
    """A run with a step that can be undone, and the moment before it ends."""
    step = {**WRITE, "compensate": {"type": "action", "action": "test.unwrite"}, "next": "wait"}
    definition = {
        "start": "ship",
        "steps": {"ship": step, "wait": SIGNALLED["steps"]["wait"], "done": END},
    }
    return start(make_flow(definition))


@pytest.mark.parametrize(
    ("kind", "state"),
    [
        (StepKind.FORWARD, ReceiptState.ABANDONED),
        (StepKind.COMPENSATION, ReceiptState.DONE),
        (StepKind.COMPENSATION, ReceiptState.SENT),
        (StepKind.COMPENSATION, ReceiptState.UNKNOWN),
    ],
)
def test_receipt_without_an_effect_of_the_step_is_not_taken_for_one(ending, kind, state):
    receipt = StepReceipt.objects.create(run=ending, step_key="ship", kind=kind, state=state)
    definition = parse_definition(ending.version.definition)

    undo.give_up_unanswered(ending)

    receipt.refresh_from_db()
    assert receipt.state == state
    assert no_return.passed(ending, definition) is False
    assert list(undo.pending(ending, definition)) == []
    assert list(audit._with_unrecorded(ending, [])) == []


def test_receipts_of_a_step_and_of_its_undo_are_apart(ending):
    forward = ReceiptKey(ending.pk, "", "ship", 1)
    backward = ReceiptKey(ending.pk, "", "ship", 1, StepKind.COMPENSATION)
    backward.sending(None, build_id="b1")
    assert forward.find() is None
    forward.sending(None, build_id="b1")

    backward.failed(None, had_no_effect=False)
    assert (forward.is_uncertain(), backward.is_uncertain()) == (False, True)
    forward.succeeded({"id": 1})

    states = StepReceipt.objects.values_list("kind", "state", "saved").order_by("kind")
    assert list(states) == [
        (StepKind.COMPENSATION, ReceiptState.UNKNOWN, {}),
        (StepKind.FORWARD, ReceiptState.DONE, {"id": 1}),
    ]


# -------------------------------------------------------------------------- without a choice


@committed
def test_postgres_takes_no_extra_query(make_flow, start, settle, scope, principal):
    """The numbers were counted before there was a choice of runtimes."""
    flow = make_flow(SIGNALLED)
    counts = {}

    def count(name, call):
        with CaptureQueriesContext(connection) as queries:
            result = call()
        counts[name] = len(queries)
        return result

    run = count("start", lambda: start(flow))
    other = start(flow)
    count("claim", lambda: runner.claim_due_runs(1))
    service.cancel_run(scope, run.pk, principal=OPERATOR)
    settle()
    count("signal", lambda: service.send_signal(scope, other.pk, "go", {}, principal=principal))
    count("cancel", lambda: service.cancel_run(scope, other.pk, principal=OPERATOR))

    assert counts == {"start": 5, "claim": 5, "signal": 5, "cancel": 7}


def test_postgres_run_is_never_acknowledged(make_flow, start, signal, cancel):
    run = start(make_flow(SIGNALLED))
    sent = signal(run)
    cancel(run)

    run.refresh_from_db()
    assert (run.runtime, run.runtime_ack_at, run.cancel_ack_at) == (
        conf.POSTGRES_RUNTIME,
        None,
        None,
    )
    assert _acknowledged(sent) is None


@committed
@pytest.mark.parametrize(
    ("status", "is_woken"),
    [(RunStatus.PENDING, True), (RunStatus.WAITING, True), (RunStatus.RUNNING, False)],
)
def test_cancel_wakes_a_worker_unless_one_has_the_run(
    make_flow, start, cancel, dispatched, status, is_woken
):
    run = start(make_flow(SIGNALLED))
    FlowRun.objects.filter(pk=run.pk).update(status=status)
    dispatched.clear()

    cancel(run)

    assert dispatched == ([("run", str(run.pk))] if is_woken else [])
