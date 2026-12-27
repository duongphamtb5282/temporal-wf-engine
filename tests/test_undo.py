"""What is undone when a run fails (AD-33). Version 1 keeps the behaviour it had."""

import json
from collections import deque
from datetime import timedelta
from urllib.parse import urlsplit

import pytest

from flow_api.views import serialize_run
from flow_common import clock
from flow_common.errors import ErrorCategory, Failure
from flow_core.domain.semantics.effects import had_no_effect
from flow_core.execution import service, undo
from flow_core.models import FlowRun, FlowSecret, ReceiptState, RunStatus, StepKind, StepStatus
from flow_integrations.http import request_step
from flow_legacy import runner

from . import actions, hooks
from .conftest import WorkerDied
from .fakes import FakeSender, HttpNetworkError, HttpResponse, HttpTimeout, json_response


def _write(next_step, **extra):
    return {"type": "action", "action": "test.write", "next": next_step, **extra}


UNWRITE = {"type": "action", "action": "test.unwrite"}
MISSING = {"id": "$.response.not_there"}


def _flow(save):
    return {
        "output": {"id": "$.vars.id"},
        "start": "first",
        "steps": {
            "first": _write("second", compensate=UNWRITE),
            "second": _write("done", compensate=UNWRITE, save=save),
            "done": {"type": "end", "outcome": "ok"},
        },
    }


def _written():
    return set(FlowSecret.objects.values_list("name", flat=True))


def _steps(run: FlowRun, kind=StepKind.FORWARD):
    return list(run.steps.filter(kind=kind).order_by("pk").values_list("step_key", "status"))


# ------------------------------------------------------------------- an action whose save fails


@pytest.mark.parametrize(
    ("semantics_version", "written"), [(2, {"first"}), (1, {"first", "second"})]
)
def test_action_whose_save_fails_is_rolled_back(
    make_flow, start, settle, semantics_version, written
):
    run = start(make_flow(_flow(MISSING), semantics_version=semantics_version))
    settle()

    run.refresh_from_db()
    assert (run.status, run.error_code) == (RunStatus.COMPENSATED, "SAVE_PATH_MISSING")
    assert _written() == written
    assert _steps(run) == [("first", StepStatus.SUCCEEDED), ("second", StepStatus.FAILED)]
    assert _steps(run, StepKind.COMPENSATION) == [("first", StepStatus.SUCCEEDED)]
    assert actions.CALLS == [("write", "first"), ("write", "second"), ("unwrite", "first")]


@pytest.mark.parametrize("semantics_version", [1, 2])
def test_action_whose_save_works_is_kept(make_flow, start, settle, semantics_version):
    run = start(make_flow(_flow({"id": "$.response.name"}), semantics_version=semantics_version))
    settle()

    run.refresh_from_db()
    assert (run.status, run.output) == (RunStatus.SUCCEEDED, {"id": "second"})
    assert _written() == {"first", "second"}


def test_rolled_back_action_can_be_handled_by_the_flow(make_flow, start, settle):
    definition = _flow(MISSING)
    definition["output"] = {}
    definition["steps"]["second"]["on_error"] = "done"

    run = start(make_flow(definition))
    settle()

    run.refresh_from_db()
    assert (run.status, run.vars) == (RunStatus.SUCCEEDED, {})
    assert _written() == {"first"}


# ----------------------------------------------------------------------- uncertain requests

OK = json_response(200, {"id": 81})
REFUSED = json_response(422, {})
TIMEOUT = HttpTimeout("x")
STALE_SECONDS = 301


def _post(name, **extra):
    return {
        "type": "request",
        "connector": "shop",
        "kind": "rest",
        "method": "POST",
        "path": f"/api/{name}",
        **extra,
    }


def _undoable(name, next_step, **extra):
    """A request with an undo that needs nothing the request has saved."""
    undo = _post(f"undo/{name}", retry={"max_attempts": 1})
    return _post(name, next=next_step, compensate=undo, **extra)


def _chain(*names, **extra):
    """The named requests one after the other. ``extra`` belongs to the last one."""
    steps = {
        name: _undoable(name, next_step, **(extra if name == names[-1] else {}))
        for name, next_step in zip(names, [*names[1:], "done"], strict=True)
    }
    return {"start": names[0], "steps": {**steps, "done": {"type": "end", "outcome": "ok"}}}


FORK = {
    "start": "fork",
    "steps": {
        "fork": {
            "type": "parallel",
            "branches": {"a": {"start": "a"}, "b": {"start": "b"}},
            "join": {"policy": "all_settled"},
            "next": "last",
        },
        "a": _undoable("a", "end_a"),
        "b": _undoable("b", "end_b"),
        "end_a": {"type": "branch_end"},
        "end_b": {"type": "branch_end"},
        "last": _undoable("last", "done"),
        "done": {"type": "end", "outcome": "ok"},
    },
}
EACH = {
    "input": {"fields": [{"name": "items", "type": "list", "default": ["x"]}]},
    "start": "each",
    "steps": {
        "each": {
            "type": "for_each",
            "items": "$.input.items",
            "item_var": "item",
            "max_items": 5,
            "concurrency": 5,
            "body": {"start": "charge"},
            "next": "done",
        },
        "charge": _undoable("charge", "end"),
        "end": {"type": "branch_end"},
        "done": {"type": "end", "outcome": "ok"},
    },
}


def _answers(**by_name):
    FakeSender.default = OK
    FakeSender.routes = {f"/api/{name}": deque(items) for name, items in by_name.items()}


def _called(prefix=""):
    paths = [urlsplit(call.url).path.removeprefix("/api/") for call in FakeSender.calls]
    return [path for path in paths if path.startswith(prefix)]


NOT_SENT = (False, None)
NO_ANSWER = (True, None)


@pytest.mark.parametrize(
    ("attempts", "certain"),
    [
        ([NOT_SENT], True),
        ([(True, 400)], True),
        ([(True, 404)], True),
        ([(True, 409)], True),
        ([(True, 429)], True),
        ([NOT_SENT, (True, 422)], True),
        ([(True, 408)], False),
        ([(True, 500)], False),
        ([(True, 503)], False),
        ([NO_ANSWER], False),
        ([(True, 200)], False),
        ([(True, 302)], False),
        ([NO_ANSWER, (True, 400)], False),
    ],
)
def test_request_failed_for_certain_only_if_every_attempt_did(attempts, certain):
    assert all(had_no_effect(sent=sent, status=status) for sent, status in attempts) is certain


@pytest.mark.parametrize(
    ("_case", "answer", "extra"),
    [
        ("no_answer", TIMEOUT, {}),
        ("connection_lost", HttpNetworkError("x", request_sent=True), {}),
        ("server_error", json_response(500, {}), {}),
        ("answer_without_the_field", OK, {"save": {"other": "$.response.body.other"}}),
    ],
)
def test_uncertain_request_is_undone_before_the_steps_before_it(
    connector, run_flow, _case, answer, extra
):
    _answers(charge=[answer])

    run = run_flow(_chain("reserve", "charge", **extra))

    assert run.status == RunStatus.COMPENSATED
    assert _called() == ["reserve", "charge", "undo/charge", "undo/reserve"]


def test_uncertain_attempt_counts_when_a_later_one_is_refused(
    connector, run_flow, settle, time_travel
):
    _answers(charge=[TIMEOUT, REFUSED])
    retry = {"max_attempts": 2, "initial_delay_seconds": 10, "jitter": 0}
    run = run_flow(_chain("reserve", "charge", idempotent=True, retry=retry))

    time_travel(11)
    settle()

    run.refresh_from_db()
    assert (run.status, run.error_code) == (RunStatus.COMPENSATED, "HTTP_422")
    assert _called("undo") == ["undo/charge", "undo/reserve"]


@pytest.mark.parametrize("position", range(5))
def test_refused_request_is_not_undone(connector, run_flow, position):
    names = ["one", "two", "three", "four", "five"]
    _answers(**{names[position]: [REFUSED]})

    run = run_flow(_chain(*names))

    assert run.status == (RunStatus.COMPENSATED if position else RunStatus.FAILED)
    assert _called("undo") == [f"undo/{name}" for name in reversed(names[:position])]


def test_uncertain_step_that_the_flow_handled_is_undone_in_its_place(connector, run_flow):
    definition = _chain("reserve", "charge", "ship")
    definition["steps"]["charge"]["on_error"] = "ship"
    _answers(charge=[TIMEOUT], ship=[REFUSED])

    run = run_flow(definition)

    assert run.status == RunStatus.COMPENSATED
    assert _called("undo") == ["undo/charge", "undo/reserve"]


def test_uncertain_requests_in_branches_are_undone_once(connector, run_flow):
    _answers(a=[TIMEOUT], b=[TIMEOUT], last=[REFUSED])

    run = run_flow(FORK)

    assert run.status == RunStatus.COMPENSATED
    assert _called()[:3] == ["a", "b", "last"]
    assert sorted(_called()[3:]) == ["undo/a", "undo/b"]


def test_version_1_does_not_undo_an_uncertain_request(connector, run_flow):
    _answers(charge=[TIMEOUT])

    run = run_flow(_chain("reserve", "charge"), semantics_version=1)

    assert run.status == RunStatus.COMPENSATED
    assert _called("undo") == ["undo/reserve"]


# ----------------------------------------------------------- a request whose worker has died


def _cancel(run, time_travel):
    time_travel(STALE_SECONDS)
    service.cancel_run(run.scope, run.pk, principal=hooks.OPERATOR)


def _pass_the_deadline(run, time_travel):
    time_travel(24 * 3600)


def _forget_the_user(run, time_travel):
    time_travel(STALE_SECONDS)


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize(
    ("definition", "before"),
    [(_chain("reserve", "charge"), ["undo/reserve"]), (EACH, [])],
    ids=["run", "branch"],
)
@pytest.mark.parametrize(
    ("interrupt", "error", "loader"),
    [
        (_cancel, "RUN_CANCELLED", None),
        (_pass_the_deadline, "RUN_DEADLINE_EXCEEDED", None),
        (_forget_the_user, "PRINCIPAL_REVOKED", lambda kind, pk: None),
    ],
)
def test_request_of_a_dead_worker_is_undone(
    connector,
    run_flow,
    settle,
    time_travel,
    die,
    settings,
    definition,
    before,
    interrupt,
    error,
    loader,
):
    _answers()
    die(reached=True, path="/api/charge")
    with pytest.raises(WorkerDied):
        run_flow(definition)
    run = FlowRun.objects.get()
    states = []
    real = FakeSender.send

    def send(self, request):
        states.append(run.receipts.get(step_key="charge").state)
        return real(self, request)

    settings.RULE_ENGINE_PRINCIPAL_LOADER = loader
    interrupt(run, time_travel)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(FakeSender, "send", send)
        for _ in range(3):
            settle()
            time_travel(STALE_SECONDS)

    run.refresh_from_db()
    assert run.status == RunStatus.COMPENSATED
    assert run.error_code == error

    assert _called("undo") == ["undo/charge", *before]
    assert set(states) == {ReceiptState.UNKNOWN}


@pytest.mark.django_db(transaction=True)
def test_answered_request_that_was_not_recorded_is_undone_with_what_it_saved(
    connector, run_flow, settle, time_travel, monkeypatch
):
    _answers()
    definition = _chain("charge", save={"charge_id": "$.response.body.id"})
    definition["steps"]["charge"]["confirm"] = {"path": "/api/charge/last"}
    definition["steps"]["charge"]["compensate"]["body"] = {"id": "$.vars.charge_id"}

    def dies(*args, **kwargs):
        raise WorkerDied

    with monkeypatch.context() as patch, pytest.raises(WorkerDied):
        patch.setattr(runner, "_succeed_step", dies)
        run_flow(definition)
    run = FlowRun.objects.get()

    _cancel(run, time_travel)
    settle()

    run.refresh_from_db()
    assert run.status == RunStatus.COMPENSATED
    assert _called() == ["charge", "undo/charge"]
    assert json.loads(FakeSender.calls[-1].body) == {"id": 81}


# ------------------------------------------------------------- branches that are still working


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize(
    ("answer", "status", "undone"),
    [
        (OK, RunStatus.COMPENSATED, ["undo/b"]),
        (TIMEOUT, RunStatus.COMPENSATED, ["undo/b"]),
        (REFUSED, RunStatus.FAILED, []),
    ],
    ids=["succeeds", "is_uncertain", "is_refused"],
)
def test_run_waits_for_a_request_in_flight_before_it_decides(
    connector, make_flow, start, settle, time_travel, on_send, answer, status, undone
):
    """Branch ``a`` is refused, which fails the run, while the request of ``b`` is under way."""
    definition = json.loads(json.dumps(FORK))
    definition["steps"]["fork"]["join"] = {"policy": "all"}
    _answers(a=[REFUSED], b=[answer])

    def fail_meanwhile(send):
        response = None
        settle()
        run.refresh_from_db()
        assert run.status == RunStatus.COMPENSATING
        assert _called("undo") == []
        response = send()
        return response

    on_send(fail_meanwhile, path="/api/b")
    run = start(make_flow(definition))
    runner.advance_run(run.pk)
    runner.advance_branch(run.branches.get(branch_key="b").pk)
    time_travel(60)
    settle()

    run.refresh_from_db()
    assert run.status == status
    assert _called("undo") == undone


@pytest.mark.django_db(transaction=True)
def test_run_waits_for_a_branch_that_has_not_sent_its_request_yet(
    connector, make_flow, start, settle, time_travel, monkeypatch
):
    """Nothing shows yet that ``b`` may change something."""
    definition = json.loads(json.dumps(FORK))
    definition["steps"]["fork"]["join"] = {"policy": "all"}
    _answers(a=[REFUSED])
    real = request_step.auth_module.apply_auth
    seen = []

    def fail_meanwhile(*args):
        monkeypatch.setattr(request_step.auth_module, "apply_auth", real)
        settle()
        run.refresh_from_db()
        seen.append((run.status, run.receipts.filter(branch_key="fork:b").exists()))
        return real(*args)

    run = start(make_flow(definition))
    runner.advance_run(run.pk)
    monkeypatch.setattr(request_step.auth_module, "apply_auth", fail_meanwhile)
    runner.advance_branch(run.branches.get(branch_key="b").pk)
    time_travel(60)
    settle()

    run.refresh_from_db()
    assert seen == [(RunStatus.COMPENSATING, False)]
    assert run.status == RunStatus.COMPENSATED
    assert _called() == ["a", "b", "undo/b"]


@pytest.mark.django_db(transaction=True)
def test_request_of_a_dead_branch_is_undone_in_its_place(
    connector, make_flow, start, settle, time_travel, die
):
    """The flow went on without ``b``, so ``b`` is not the last thing that happened."""
    definition = json.loads(json.dumps(FORK))
    definition["steps"]["fork"]["join"] = {"policy": "any"}
    definition["steps"]["last"]["next"] = "bad"
    definition["steps"]["bad"] = _post("bad", next="done")
    _answers(bad=[REFUSED])
    run = start(make_flow(definition))
    runner.advance_run(run.pk)
    die(reached=True, path="/api/b")
    with pytest.raises(WorkerDied):
        runner.advance_branch(run.branches.get(branch_key="b").pk)

    settle()
    for _ in range(3):
        time_travel(STALE_SECONDS)
        settle()

    run.refresh_from_db()
    assert run.status == RunStatus.COMPENSATED
    assert _called() == ["b", "a", "last", "bad", "undo/last", "undo/a", "undo/b"]


@pytest.mark.django_db(transaction=True)
def test_requests_of_two_dead_branches_are_undone_last_one_first(
    connector, make_flow, start, settle, time_travel, die
):
    _answers()
    run = start(make_flow(FORK))
    runner.advance_run(run.pk)
    for name in ("a", "b"):
        die(reached=True, path=f"/api/{name}")
        with pytest.raises(WorkerDied):
            runner.advance_branch(run.branches.get(branch_key=name).pk)

    _cancel(run, time_travel)
    for _ in range(3):
        settle()
        time_travel(STALE_SECONDS)

    run.refresh_from_db()
    assert run.status == RunStatus.COMPENSATED
    assert _called() == ["a", "b", "undo/b", "undo/a"]


def test_step_that_succeeded_after_a_retry_is_undone(connector, run_flow, settle, time_travel):
    """A GET has no receipt, so only its last attempt tells that it succeeded."""
    _answers(hold=[json_response(503, {})], ship=[REFUSED])
    definition = _chain("hold", "ship")
    retry = {"max_attempts": 2, "initial_delay_seconds": 10, "jitter": 0}
    definition["steps"]["hold"] |= {"method": "GET", "retry": retry}
    run = run_flow(definition)

    time_travel(11)
    settle()

    run.refresh_from_db()
    assert run.status == RunStatus.COMPENSATED
    assert _called() == ["hold", "hold", "ship", "undo/hold"]


# ------------------------------------------------------------------------- host code that leaks


@pytest.mark.parametrize("semantics_version", [1, 2])
def test_action_that_leaks_an_engine_error_has_crashed(run_flow, semantics_version):
    definition = _flow({})
    definition["output"] = {}
    definition["steps"]["first"]["action"] = "test.leak"

    run = run_flow(definition, semantics_version=semantics_version)

    assert (run.status, run.error_code) == (RunStatus.FAILED, "ACTION_CRASHED")


# ----------------------------------------------------------- a service that cannot undo it now

DOWN = json_response(503, {})
MINUTE = 60
NOT_READY = {"ref": "$.response.body.ready", "op": "eq", "value": False}


def _undo_that_waits(run_flow, **kwargs):
    """``ship`` is refused, and the service that must undo ``charge`` answers 503 from now on."""
    _answers(ship=[REFUSED], **{"undo/charge": [DOWN] * 5000})
    definition = _chain("reserve", "charge", "ship")
    del definition["steps"]["charge"]["compensate"]["retry"]
    run = run_flow(definition, **kwargs)
    assert run.status == RunStatus.COMPENSATING
    return run


def _wait_until(moment, run, settle, time_travel):
    """Go from one attempt to the next until ``moment``, and return the longest wait."""
    longest = timedelta()
    while run.status == RunStatus.COMPENSATING and run.resume_at <= moment:
        wait = run.resume_at - clock.now()
        longest = max(longest, wait)
        time_travel(wait.total_seconds())
        settle()
        run.refresh_from_db()
    if clock.now() < moment:
        _jump_to(moment, run, settle, time_travel)
    return longest


def _jump_to(moment, run, settle, time_travel):
    time_travel((moment - clock.now()).total_seconds())
    settle()
    run.refresh_from_db()


def test_undo_waits_almost_a_day_for_the_service(connector, run_flow, settle, time_travel):
    """Step by step through the first and the last hour, with one jump between them."""
    began = clock.now()
    run = _undo_that_waits(run_flow)

    first_hour = _wait_until(began + timedelta(hours=1), run, settle, time_travel)
    # The quick attempts of the policy, and then one every four to five minutes.
    assert 12 <= _called().count("undo/charge") <= 20
    _jump_to(began + timedelta(hours=23), run, settle, time_travel)
    last_hour = _wait_until(began + timedelta(hours=23, minutes=59), run, settle, time_travel)

    assert run.status == RunStatus.COMPENSATING
    assert timedelta(minutes=4) <= first_hour <= timedelta(minutes=5)
    assert timedelta(minutes=4) <= last_hour <= timedelta(minutes=5)
    assert clock.now() > run.deadline_at

    FakeSender.routes["/api/undo/charge"].clear()
    _wait_until(began + timedelta(hours=24), run, settle, time_travel)
    assert (run.status, run.needs_attention) == (RunStatus.COMPENSATED, False)
    assert _called("undo")[-2:] == ["undo/charge", "undo/reserve"]


def test_undo_is_given_up_after_a_day(connector, run_flow, settle, time_travel):
    began = clock.now()
    run = _undo_that_waits(run_flow)

    _jump_to(began + timedelta(hours=23, minutes=50), run, settle, time_travel)
    _wait_until(began + timedelta(hours=24, seconds=1), run, settle, time_travel)

    assert (run.status, run.error_code) == (RunStatus.COMPENSATION_FAILED, "HTTP_422")
    assert run.needs_attention is True
    assert run.finished_at - began == timedelta(hours=24)
    assert set(_called("undo")) == {"undo/charge"}


def test_each_undo_has_a_day_of_its_own(connector, run_flow, settle, time_travel):
    run = _undo_that_waits(run_flow)
    FakeSender.routes["/api/undo/charge"].clear()
    FakeSender.routes["/api/undo/reserve"] = deque([DOWN] * 2)

    for _ in range(3):
        time_travel(timedelta(hours=20).total_seconds())
        settle()

    run.refresh_from_db()
    assert (run.status, run.needs_attention) == (RunStatus.COMPENSATED, False)


def test_version_1_gives_up_after_five_attempts(connector, run_flow, settle, time_travel):
    began = clock.now()
    run = _undo_that_waits(run_flow, semantics_version=1)

    _wait_until(began + timedelta(hours=1), run, settle, time_travel)

    assert (run.status, run.needs_attention) == (RunStatus.COMPENSATION_FAILED, True)
    assert _called("undo") == ["undo/charge"] * 5


@pytest.mark.parametrize("status", [400, 404, 409, 422])
def test_refused_undo_is_not_repeated(connector, run_flow, status):
    _answers(ship=[REFUSED], **{"undo/charge": [json_response(status, {})]})
    definition = _chain("reserve", "charge", "ship")
    del definition["steps"]["charge"]["compensate"]["retry"]

    run = run_flow(definition)

    assert (run.status, run.needs_attention) == (RunStatus.COMPENSATION_FAILED, True)
    assert _called("undo") == ["undo/charge"]


@pytest.mark.parametrize(
    ("_case", "answer"),
    [
        ("no_answer", TIMEOUT),
        ("not_connected", HttpNetworkError("x", request_sent=False)),
        ("broken", json_response(500, {})),
        ("busy", json_response(429, {}, {"retry-after": "7200"})),
    ],
)
def test_unavailable_service_is_asked_again_whatever_the_step_says(
    connector, run_flow, settle, time_travel, _case, answer
):
    """``max_attempts`` ends the quick attempts only."""
    _answers(ship=[REFUSED], **{"undo/charge": [answer] * 2})
    run = run_flow(_chain("reserve", "charge", "ship"))
    assert run.status == RunStatus.COMPENSATING

    for _ in range(2):
        time_travel(5 * MINUTE)
        settle()

    run.refresh_from_db()
    assert run.status == RunStatus.COMPENSATED
    assert _called("undo") == ["undo/charge"] * 3 + ["undo/reserve"]


@pytest.mark.parametrize(
    ("code", "category", "status", "expected"),
    [
        ("NETWORK_ERROR", ErrorCategory.UNAVAILABLE, None, True),
        ("ACTION_CRASHED", ErrorCategory.INTERNAL, None, True),
        ("CONNECTOR_UNAVAILABLE", ErrorCategory.INTERNAL, None, True),
        ("HTTP_500", ErrorCategory.INTERNAL, 500, True),
        ("RESPONSE_TOO_LARGE", ErrorCategory.INTERNAL, 429, True),
        ("HTTP_501", ErrorCategory.INTERNAL, 501, False),
        ("RESPONSE_TOO_LARGE", ErrorCategory.INTERNAL, 200, False),
        ("HTTP_422", ErrorCategory.VALIDATION, 422, False),
        ("AUTH_TOKEN_REJECTED", ErrorCategory.INTERNAL, None, False),
        ("REQUEST_BLOCKED", ErrorCategory.INTERNAL, None, False),
        ("ACTION_OUTPUT_INVALID", ErrorCategory.INTERNAL, None, False),
        ("OUT_OF_STOCK", ErrorCategory.INTERNAL, None, False),
    ],
)
def test_only_what_may_work_later_is_repeated(code, category, status, expected):
    assert undo.may_work_later(Failure(code, category), status) is expected


def _too_large(status):
    return HttpResponse(status=status, headers={}, body=b"x", truncated=True)


def test_unavailable_service_with_a_long_error_page_is_asked_again(
    connector, run_flow, settle, time_travel
):
    _answers(ship=[REFUSED], **{"undo/charge": [_too_large(503)]})
    run = run_flow(_chain("reserve", "charge", "ship"))
    assert run.status == RunStatus.COMPENSATING

    time_travel(5 * MINUTE)
    settle()

    run.refresh_from_db()
    assert run.status == RunStatus.COMPENSATED
    assert _called("undo") == ["undo/charge"] * 2 + ["undo/reserve"]


def test_undo_with_a_long_answer_has_worked(connector, run_flow):
    _answers(ship=[REFUSED], **{"undo/charge": [_too_large(200)]})

    run = run_flow(_chain("reserve", "charge", "ship"))

    assert (run.status, run.needs_attention) == (RunStatus.COMPENSATED, False)
    assert _called("undo") == ["undo/charge", "undo/reserve"]


@pytest.mark.parametrize(
    ("_case", "undo"),
    [
        ("long_refusal", {}),
        ("polls", {"retry": {"max_attempts": 1, "retry_when": NOT_READY}}),
        ("may_hold_errors", {"kind": "graphql", "document": "mutation { undo }"}),
        ("other_status_expected", {"expect_status": [204]}),
    ],
)
def test_long_answer_that_does_not_say_it_worked_needs_attention(connector, run_flow, _case, undo):
    answer = _too_large(422 if _case == "long_refusal" else 200)
    _answers(ship=[REFUSED], **{"undo/charge": [answer]})
    definition = _chain("reserve", "charge", "ship")
    definition["steps"]["charge"]["compensate"] |= undo

    run = run_flow(definition)

    assert (run.status, run.needs_attention) == (RunStatus.COMPENSATION_FAILED, True)
    assert _called("undo") == ["undo/charge"]


@pytest.mark.parametrize("status", [200, 503])
def test_version_1_takes_a_long_answer_as_a_refusal(connector, run_flow, status):
    _answers(ship=[REFUSED], **{"undo/charge": [_too_large(status)]})

    run = run_flow(_chain("reserve", "charge", "ship"), semantics_version=1)

    assert (run.status, run.needs_attention) == (RunStatus.COMPENSATION_FAILED, True)
    assert _called("undo") == ["undo/charge"]


def test_version_1_does_not_wait_for_a_connector_that_is_switched_off(
    connector, run_flow, settle, time_travel
):
    run = _undo_that_waits(run_flow, semantics_version=1)
    connector.enabled = False
    connector.save(update_fields=["enabled"])

    time_travel(5 * MINUTE)
    settle()

    run.refresh_from_db()
    assert (run.status, run.needs_attention) == (RunStatus.COMPENSATION_FAILED, True)
    assert _called("undo") == ["undo/charge"]


@pytest.mark.django_db(transaction=True)
def test_version_1_does_not_wait_for_a_branch_that_still_works(
    connector, make_flow, start, settle, on_send
):
    """Nothing is recorded as done, so there is nothing to undo."""
    definition = json.loads(json.dumps(FORK))
    definition["steps"]["fork"]["join"] = {"policy": "all"}
    _answers(a=[REFUSED])
    seen = []

    def look(send):
        settle()
        run.refresh_from_db()
        seen.append((run.status, run.branches.get(branch_key="b").status))
        return send()

    on_send(look, path="/api/b")
    run = start(make_flow(definition, semantics_version=1))
    runner.advance_run(run.pk)
    runner.advance_branch(run.branches.get(branch_key="b").pk)

    assert seen == [(RunStatus.FAILED, "RUNNING")]
    assert _called("undo") == []


@pytest.mark.parametrize("status", [429, 503])
def test_undo_waits_for_an_unavailable_token_service(
    connector, run_flow, settle, time_travel, status
):
    token = json_response(200, {"access_token": "t"})
    answers = {"/token": [json_response(status, {}), token]}
    run = _refused_undo(connector, run_flow, auth=OAUTH, answers=answers, retry={})
    assert run.status == RunStatus.COMPENSATING

    time_travel(5 * MINUTE)
    settle()

    run.refresh_from_db()
    assert run.status == RunStatus.COMPENSATED
    assert _called("undo") == ["undo/charge", "undo/reserve"]


def test_undo_waits_for_a_connector_that_is_switched_off(connector, run_flow, settle, time_travel):
    run = _undo_that_waits(run_flow)
    FakeSender.routes["/api/undo/charge"].clear()
    connector.enabled = False
    connector.save(update_fields=["enabled"])
    time_travel(5 * MINUTE)
    settle()
    run.refresh_from_db()
    assert run.status == RunStatus.COMPENSATING

    connector.enabled = True
    connector.save(update_fields=["enabled"])
    time_travel(5 * MINUTE)
    settle()

    run.refresh_from_db()
    assert run.status == RunStatus.COMPENSATED


OAUTH = {
    "type": "oauth2_client_credentials",
    "token_url": "https://login.example.com/token",
    "client_id": "engine",
    "client_secret_ref": "shop-token",
}


def _refused_undo(connector, run_flow, *, answers=None, auth=None, retry=None, **kwargs):
    """Without ``retry`` the undo has the default one, like most undos."""
    if auth is not None:
        connector.auth_profiles |= {"undo": auth}
        connector.save(update_fields=["auth_profiles"])
    _answers(ship=[REFUSED])
    FakeSender.routes |= {path: deque(items) for path, items in (answers or {}).items()}
    definition = _chain("reserve", "charge", "ship")
    undo_charge = definition["steps"]["charge"]["compensate"]
    del undo_charge["retry"]
    undo_charge |= {"auth": "undo"} if auth is not None else {}
    undo_charge |= {"retry": retry} if retry is not None else {}
    return run_flow(definition, **kwargs)


REFUSALS = {
    "missing_secret": {"auth": {"type": "bearer", "token_ref": "absent"}},
    "rejected_client": {"auth": OAUTH, "answers": {"/token": [json_response(401, {})] * 9}},
    "rejected_token": {"answers": {"/api/undo/charge": [json_response(401, {})] * 9}},
    "not_implemented": {"answers": {"/api/undo/charge": [json_response(501, {})] * 9}},
}


@pytest.mark.parametrize("_case", REFUSALS)
def test_refusal_needs_attention_at_once(connector, run_flow, _case):
    """Also with the default ``retry``, which repeats internal errors in version 1."""
    run = _refused_undo(connector, run_flow, **REFUSALS[_case])

    assert (run.status, run.needs_attention) == (RunStatus.COMPENSATION_FAILED, True)
    assert "undo/reserve" not in _called("undo")
    assert run.steps.filter(kind=StepKind.COMPENSATION).count() == 1


@pytest.mark.parametrize("_case", ["missing_secret", "rejected_client", "not_implemented"])
def test_version_1_repeats_internal_errors_five_times(
    connector, run_flow, settle, time_travel, _case
):
    run = _refused_undo(connector, run_flow, **REFUSALS[_case], semantics_version=1)

    for _ in range(4):
        assert run.status == RunStatus.COMPENSATING
        time_travel(MINUTE)
        settle()
        run.refresh_from_db()

    assert run.status == RunStatus.COMPENSATION_FAILED
    assert run.steps.filter(kind=StepKind.COMPENSATION).count() == 5


def test_refusal_is_repeated_if_the_author_asks_for_it(connector, run_flow, settle, time_travel):
    retry = {"max_attempts": 2, "retry_on": {"status": [501]}}
    run = _refused_undo(connector, run_flow, **REFUSALS["not_implemented"], retry=retry)
    assert run.status == RunStatus.COMPENSATING

    time_travel(MINUTE)
    settle()

    run.refresh_from_db()
    assert run.status == RunStatus.COMPENSATION_FAILED
    assert _called("undo") == ["undo/charge"] * 2


def test_each_branch_has_a_day_of_its_own(connector, run_flow, settle, time_travel):
    """The same step in two branches. The second undo starts when the first is done, after 20 hours."""
    definition = json.loads(json.dumps(EACH))
    definition["input"]["fields"][0]["default"] = ["x", "y"]
    definition["steps"]["each"]["next"] = "ship"
    definition["steps"]["ship"] = _undoable("ship", "done")
    _answers(ship=[REFUSED], **{"undo/charge": [DOWN]})
    run = run_flow(definition)

    time_travel(timedelta(hours=20).total_seconds())
    FakeSender.routes["/api/undo/charge"] = deque([json_response(200, {}), DOWN, DOWN])
    settle()
    for _ in range(2):
        time_travel(timedelta(hours=11).total_seconds())
        settle()

    run.refresh_from_db()
    assert (run.status, run.needs_attention) == (RunStatus.COMPENSATED, False)
    assert _called("undo") == ["undo/charge"] * 5


def test_run_that_ends_in_another_way_needs_no_attention(connector, run_flow):
    _answers(charge=[REFUSED])

    run = run_flow(_chain("reserve", "charge"))

    assert (run.status, run.needs_attention) == (RunStatus.COMPENSATED, False)
    assert serialize_run(run)["needs_attention"] is False


def test_question_before_an_undo_is_repeated_like_the_undo(
    connector, run_flow, settle, time_travel
):
    """Each of the two has a day: the service comes back after 20 hours, and then again."""
    definition = _chain("charge", save={"charge_id": "$.response.body.id"})
    definition["steps"]["charge"]["confirm"] = {"path": "/api/ask"}
    definition["steps"]["charge"]["compensate"]["body"] = {"id": "$.vars.charge_id"}
    _answers(charge=[TIMEOUT], ask=[TIMEOUT, DOWN], **{"undo/charge": [DOWN]})
    run = run_flow(definition)

    for _ in range(2):
        assert run.status == RunStatus.COMPENSATING
        time_travel(timedelta(hours=20).total_seconds())
        settle()
        run.refresh_from_db()

    assert run.status == RunStatus.COMPENSATED
    assert _called() == ["charge", "ask", "ask", "ask", "undo/charge", "undo/charge"]


def test_question_before_an_undo_is_given_up_after_a_day(connector, run_flow, settle, time_travel):
    """Its day is counted from its own first attempt. The undo itself has not begun."""
    definition = _chain("charge", save={"charge_id": "$.response.body.id"})
    definition["steps"]["charge"]["confirm"] = {"path": "/api/ask"}
    definition["steps"]["charge"]["compensate"]["body"] = {"id": "$.vars.charge_id"}
    _answers(charge=[TIMEOUT], ask=[TIMEOUT, DOWN, DOWN])
    run = run_flow(definition)
    assert run.status == RunStatus.COMPENSATING

    time_travel(timedelta(hours=24).total_seconds())
    settle()

    run.refresh_from_db()
    assert (run.status, run.needs_attention) == (RunStatus.COMPENSATION_FAILED, True)
    assert _called() == ["charge", "ask", "ask", "ask"]
