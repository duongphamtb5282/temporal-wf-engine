"""One attempt of one step, as a runtime without step rows and claims uses it (TMP-02).

``runner.py`` uses the same functions, so what a flow does with them is tested in the tests of the
runner. These tests are about what a runtime may rely on: what is committed when, what a result
says, and that nothing about the run itself is written."""

from contextlib import contextmanager
from dataclasses import replace
from datetime import timedelta

import pytest
from django.db import connection, transaction

from flow_common import clock, conf
from flow_common.errors import ErrorCategory, Failure
from flow_common.principal import Principal
from flow_core.domain.schema.definition import parse_definition
from flow_core.execution import attempts
from flow_core.execution.attempts import Attempt, StepOutcome, UndoOutcome
from flow_core.execution.finalize import StaleClaim
from flow_core.execution.no_return import CancelledInTime
from flow_core.execution.undo import Effect, Undo
from flow_core.models import (
    FlowOutbox,
    FlowRun,
    FlowSecret,
    FlowStepRun,
    ReceiptState,
    StepKind,
    StepReceipt,
    StepStatus,
)

from .fakes import FakeSender, HttpNetworkError, HttpTimeout, json_response

BUILD = "build-7"
FOUND = json_response(200, {"id": 81})
EMPTY = json_response(200, {})
ABSENT = json_response(404, {})
REFUSED = json_response(422, {})
DOWN = json_response(503, {})
TIMEOUT = HttpTimeout("x")
RETRY_SECONDS = 10
TIMED_OUT = Failure("REQUEST_TIMEOUT", ErrorCategory.UNAVAILABLE)
LOST = Failure("REQUEST_OUTCOME_UNKNOWN", ErrorCategory.UNAVAILABLE)


def _request(name, **extra):
    return {
        "type": "request",
        "connector": "shop",
        "kind": "rest",
        "method": "POST",
        "path": f"/api/{name}",
        **extra,
    }


def _charge(**extra):
    return _request(
        "charge", **{"save": {"charge_id": "$.response.body.id"}, "next": "done", **extra}
    )


def _write(**extra):
    return {"type": "action", "action": "test.write", "next": "done", **extra}


MESSAGE = {"type": "publish", "topic": "orders", "next": "done"}
WITH_ID = {"payload": {"id": "$.vars.id"}}
CONFIRM = {"path": "/api/ask"}
RETRY = {"max_attempts": 3, "initial_delay_seconds": RETRY_SECONDS, "jitter": 0}


@pytest.fixture(autouse=True)
def _build(settings):
    settings.RULE_ENGINE_BUILD_ID = BUILD


@pytest.fixture
def attempt_of(connector, make_flow, start):
    """An attempt of a step ``work``, by a caller that has the run unless ``owns`` is False.

    ``owned`` counts how often the caller was asked for the run."""

    def make(step, *, semantics_version=2, owns=True, **values):
        definition = {
            "start": "work",
            "steps": {"work": step, "done": {"type": "end", "outcome": "ok"}},
        }
        flow = make_flow(definition, semantics_version=semantics_version)
        run = start(flow, mode="async")
        run = FlowRun.objects.select_related("flow", "version").get(pk=run.pk)

        @contextmanager
        def owned():
            with transaction.atomic():
                make.asked += 1
                if not owns:
                    raise StaleClaim(str(run.pk))
                yield

        make.asked = 0
        attempt = Attempt(
            **{
                "run": run,
                "branch_key": "",
                "step_key": "work",
                "number": 1,
                "vars": {},
                "principal": _principal(),
                "deadline_at": run.deadline_at,
                "owned": owned,
                **values,
            }
        )
        return attempt, parse_definition(run.version.definition).steps["work"]

    return make


def _principal(*permissions):
    return Principal(kind="user", id="7", permissions=frozenset(permissions))


@pytest.fixture
def run_is_untouched(attempt_of):
    """The run as it was before the attempt, and no step row."""

    def check(attempt):
        fields = ("status", "current_step", "step_attempt", "vars", "claim_epoch", "resume_at")
        before = {name: getattr(attempt.run, name) for name in fields}
        assert FlowRun.objects.values(*fields).get(pk=attempt.run.pk) == before
        assert FlowStepRun.objects.exists() is False

    return check


def _receipts():
    return list(StepReceipt.objects.order_by("pk").values_list("attempt", "state", "saved"))


# ---------------------------------------------------------------------------------- an action


def test_action_gives_what_it_saves(attempt_of, run_is_untouched):
    attempt, step = attempt_of(_write(save={"name": "$.response.name"}), vars={"other": 1})

    with attempt.owned():
        outcome = attempts.run_action(attempt, step)

    assert outcome == StepOutcome(saved={"name": "work"}, build=BUILD)
    assert FlowSecret.objects.get(ciphertext="x").name == "work"
    run_is_untouched(attempt)


@pytest.mark.django_db(transaction=True)
def test_effect_of_an_action_commits_with_what_the_caller_writes(attempt_of):
    attempt, step = attempt_of(_write())

    with pytest.raises(ZeroDivisionError), attempt.owned():
        attempts.run_action(attempt, step)
        assert FlowSecret.objects.filter(ciphertext="x").exists() is True
        raise ZeroDivisionError

    assert FlowSecret.objects.filter(ciphertext="x").exists() is False


@pytest.mark.parametrize(("semantics_version", "stays"), [(1, True), (2, False)])
def test_failed_save_leaves_the_transaction_usable(attempt_of, semantics_version, stays):
    attempt, step = attempt_of(
        _write(save={"name": "$.response.nothing"}), semantics_version=semantics_version
    )

    with attempt.owned():
        outcome = attempts.run_action(attempt, step)
        FlowSecret.objects.create(name="receipt of the caller", ciphertext="y")

    failure = Failure("SAVE_PATH_MISSING", ErrorCategory.INTERNAL)
    assert outcome == StepOutcome(failure=failure, build=BUILD)
    assert FlowSecret.objects.filter(ciphertext="x").exists() is stays
    assert FlowSecret.objects.filter(ciphertext="y").exists() is True


@pytest.mark.parametrize(
    ("_case", "step", "failure"),
    [
        (
            "forbidden",
            _write(action="test.protected"),
            Failure("ACTION_FORBIDDEN", ErrorCategory.FORBIDDEN),
        ),
        (
            "too_slow",
            _write(action="test.slow"),
            Failure("ACTION_TIMEOUT", ErrorCategory.UNAVAILABLE),
        ),
    ],
)
def test_refused_action_is_a_result(attempt_of, _case, step, failure):
    attempt, step = attempt_of(step)

    with attempt.owned():
        outcome = attempts.run_action(attempt, step)

    assert outcome == StepOutcome(failure=failure, build=BUILD)
    assert FlowSecret.objects.filter(name="written-by-slow").exists() is False


def test_final_action_does_not_happen_after_a_cancel(attempt_of):
    attempt, step = attempt_of(_write(no_return=True))
    FlowRun.objects.filter(pk=attempt.run.pk).update(cancel_requested=True)

    with pytest.raises(CancelledInTime), attempt.owned():
        attempts.run_action(attempt, step)

    assert FlowSecret.objects.filter(ciphertext="x").exists() is False


# ---------------------------------------------------------------------- a message and a child


def test_message_is_queued_once(attempt_of, run_is_untouched, settings):
    settings.RULE_ENGINE_PUBLISH_TOPICS = ["orders"]
    attempt, step = attempt_of(MESSAGE, vars={"id": 4}, branch_key="fork:a")
    step = step.model_copy(update=WITH_ID)

    with attempt.owned():
        outcome = attempts.queue_message(attempt, step)
    with pytest.raises(StaleClaim), attempt.owned():
        attempts.queue_message(attempt, step)

    message = FlowOutbox.objects.get()
    assert outcome == StepOutcome(build=BUILD)
    assert (message.branch_key, message.step_key, message.payload) == ("fork:a", "work", {"id": 4})
    run_is_untouched(attempt)


def test_message_without_its_value_is_a_result(attempt_of, settings):
    settings.RULE_ENGINE_PUBLISH_TOPICS = ["orders"]
    attempt, step = attempt_of(MESSAGE)
    step = step.model_copy(update=WITH_ID)

    with attempt.owned():
        outcome = attempts.queue_message(attempt, step)

    failure = Failure("REFERENCE_MISSING", ErrorCategory.VALIDATION)
    assert outcome == StepOutcome(failure=failure, build=BUILD)
    assert FlowOutbox.objects.exists() is False


def test_child_is_started_once_with_a_deadline_of_its_own(attempt_of, all_clocks):
    attempt, step = attempt_of(_write(detach=True), vars={"id": 4}, branch_key="fork:a")
    all_clocks(100)

    for _ in range(2):
        with attempt.owned():
            outcome = attempts.spawn_child(attempt, deadline_seconds=60)
            assert outcome == StepOutcome()

    child = FlowRun.objects.exclude(pk=attempt.run.pk).get()
    assert child.idempotency_key == f"detach:{attempt.run.pk}:fork:a:work"
    assert (child.parent_run_id, child.detached_step) == (attempt.run.pk, "work")
    assert (child.vars, child.deadline_at) == ({"id": 4}, clock.now() + timedelta(seconds=60))
    assert FlowSecret.objects.filter(ciphertext="x").exists() is False


# ---------------------------------------------------------------------------------- a request


@pytest.mark.django_db(transaction=True)
def test_receipt_is_committed_before_the_request_leaves(attempt_of, on_send, run_is_untouched):
    FakeSender.push(FOUND)
    attempt, step = attempt_of(_charge(), vars={"other": 1})
    seen = []

    def look(send):
        seen.append((connection.in_atomic_block, _receipts()))
        return send()

    on_send(look)
    outcome = attempts.send_request(attempt, step)

    assert seen == [(False, [(1, ReceiptState.SENT, {})])]
    assert _receipts() == [(1, ReceiptState.DONE, {"charge_id": 81})]
    assert (outcome.saved, outcome.http_status) == ({"charge_id": 81}, 200)
    assert (outcome.status, outcome.build) == (StepStatus.SUCCEEDED, BUILD)
    run_is_untouched(attempt)


def test_caller_that_lost_the_run_does_not_send(attempt_of):
    attempt, step = attempt_of(_charge(), owns=False)

    with pytest.raises(StaleClaim):
        attempts.send_request(attempt, step)

    assert FakeSender.calls == []
    assert _receipts() == []


def test_final_request_does_not_leave_after_a_cancel(attempt_of):
    attempt, step = attempt_of(_charge(no_return=True, confirm=CONFIRM))
    FlowRun.objects.filter(pk=attempt.run.pk).update(cancel_requested=True)

    with pytest.raises(CancelledInTime):
        attempts.send_request(attempt, step)

    assert FakeSender.calls == []
    assert _receipts() == []


def test_saved_answer_is_returned_without_sending(attempt_of):
    FakeSender.push(FOUND)
    attempt, step = attempt_of(_charge())
    attempts.send_request(attempt, step)
    StepReceipt.objects.update(build_id="earlier")

    again = attempts.send_request(attempt, step)

    assert again == StepOutcome(saved={"charge_id": 81}, build="earlier")
    assert len(FakeSender.calls) == 1


def test_unsafe_request_without_an_answer_is_not_sent_again(attempt_of):
    attempt, step = attempt_of(_charge(retry=RETRY))
    attempt.receipt.sending(None, build_id="earlier")

    outcome = attempts.send_request(attempt, step)

    assert outcome == StepOutcome(failure=LOST, uncertain=True, build="earlier")
    assert FakeSender.calls == []
    assert _receipts() == [(1, ReceiptState.UNKNOWN, {})]


def test_reading_request_has_no_receipt_and_no_build(attempt_of):
    FakeSender.push(TIMEOUT)
    attempt, step = attempt_of(_charge(method="GET"))

    outcome = attempts.send_request(attempt, step)

    assert (outcome.failure, outcome.uncertain, outcome.build) == (TIMED_OUT, False, "")
    assert (attempt_of.asked, _receipts()) == (0, [])


@pytest.mark.parametrize(
    ("_case", "seconds_left", "delay", "status"),
    [
        ("in_time", RETRY_SECONDS + 1, RETRY_SECONDS, StepStatus.RETRYING),
        ("after_the_deadline", RETRY_SECONDS, None, StepStatus.FAILED),
    ],
)
def test_result_says_whether_to_try_again(
    attempt_of, time_travel, _case, seconds_left, delay, status
):
    """The deadline is the one of the attempt, which may be later than that of the row."""
    FakeSender.push(DOWN)
    attempt, step = attempt_of(
        _charge(idempotent=True, retry=RETRY),
        deadline_at=clock.now() + timedelta(seconds=seconds_left),
    )

    outcome = attempts.send_request(attempt, step)

    assert outcome.failure == Failure("HTTP_503", ErrorCategory.UNAVAILABLE)
    assert (outcome.delay_seconds, outcome.status, outcome.http_status) == (delay, status, 503)


@pytest.mark.parametrize(
    ("_case", "answers", "uncertain"),
    [
        ("refused", [REFUSED], False),
        ("no_answer", [TIMEOUT], True),
        ("answer_without_the_value", [EMPTY], True),
        ("never_left", [HttpNetworkError("x", request_sent=False)], False),
        ("refused_after_no_answer", [TIMEOUT, REFUSED], True),
        ("refused_twice", [json_response(429, {}), REFUSED], False),
    ],
)
def test_result_says_whether_the_request_may_have_worked(attempt_of, _case, answers, uncertain):
    FakeSender.queue.extend(answers)
    retry = {**RETRY, "max_attempts": len(answers)}
    first, step = attempt_of(_charge(idempotent=True, retry=retry))

    for number in range(1, len(answers) + 1):
        outcome = attempts.send_request(replace(first, number=number), step)

    assert (outcome.status, outcome.uncertain) == (StepStatus.FAILED, uncertain)


def test_caller_settles_what_confirm_found(attempt_of):
    """The receipt and the success of the step are for one transaction, which is the caller's."""
    FakeSender.queue.extend([TIMEOUT, FOUND])
    attempt, step = attempt_of(_charge(confirm=CONFIRM))

    outcome = attempts.send_request(attempt, step)

    assert (outcome.status, outcome.confirmed) == (StepStatus.SUCCEEDED, True)
    assert (outcome.saved, outcome.http_status) == ({"charge_id": 81}, 200)
    assert _receipts() == [(1, ReceiptState.UNKNOWN, {})]
    attempt.receipt.confirmed(outcome.saved)
    assert _receipts() == [(1, ReceiptState.DONE, {"charge_id": 81})]


def test_question_without_a_result_keeps_the_failure(attempt_of):
    FakeSender.queue.extend([TIMEOUT, ABSENT])
    attempt, step = attempt_of(_charge(confirm=CONFIRM))

    outcome = attempts.send_request(attempt, step)

    assert (outcome.failure, outcome.uncertain, outcome.confirmed) == (TIMED_OUT, True, False)
    assert outcome.http_status is None


# ------------------------------------------------------------------------- one round of undo

BY_CHARGE = _request("refund", body={"id": "$.vars.charge_id"}, retry=RETRY)
BY_ORDER = _request("refund", body={"order": 5}, retry=RETRY)


def _undo(step, *, uncertain=False, saved=None):
    return Undo(Effect("", "work", saved or {}, uncertain), step)


def _no_time():
    raise AssertionError("Nobody needs to know when the undo began.")


def _asked_paths():
    return [call.url.removeprefix("https://shop.example.com/api/") for call in FakeSender.calls]


def test_certain_step_is_undone_without_a_question(attempt_of, run_is_untouched):
    attempt, step = attempt_of(_charge(confirm=CONFIRM, compensate=BY_CHARGE), vars={"a": 1})
    undo = _undo(step, saved={"charge_id": 81})

    assert attempts.ask_before_undo(attempt, undo, began=_no_time) is None
    outcome = attempts.run_undo(attempt, undo, began=_no_time)

    assert outcome == UndoOutcome(
        kind=StepKind.COMPENSATION,
        status=StepStatus.SUCCEEDED,
        http_status=200,
        duration_ms=outcome.duration_ms,
        starts_over=True,
        build=BUILD,
    )
    call = FakeSender.calls[0]
    assert (call.body, call.headers["Idempotency-Key"]) == (
        b'{"id": 81}',
        f"{attempt.run.pk}::work:compensate",
    )
    run_is_untouched(attempt)


@pytest.mark.parametrize(
    ("_case", "compensate", "answer", "expected"),
    [
        ("found", BY_CHARGE, FOUND, (StepKind.CONFIRM, StepStatus.SUCCEEDED, True)),
        ("found_not_needed", BY_ORDER, FOUND, (StepKind.CONFIRM, StepStatus.SUCCEEDED, False)),
        ("absent", BY_CHARGE, ABSENT, (StepKind.COMPENSATION, StepStatus.SKIPPED, True)),
        ("absent_not_needed", BY_ORDER, ABSENT, None),
        ("down", BY_CHARGE, DOWN, (StepKind.CONFIRM, StepStatus.RETRYING, False)),
        ("down_not_needed", BY_ORDER, DOWN, None),
        ("refused", BY_CHARGE, REFUSED, (StepKind.CONFIRM, StepStatus.FAILED, False)),
    ],
)
def test_question_before_the_undo(attempt_of, _case, compensate, answer, expected):
    FakeSender.push(answer)
    attempt, step = attempt_of(_charge(confirm=CONFIRM, compensate=compensate))

    outcome = attempts.ask_before_undo(attempt, _undo(step, uncertain=True), began=clock.now)

    found = outcome and (outcome.kind, outcome.status, outcome.starts_over)
    assert found == expected
    assert _asked_paths() == ["ask"]
    if expected is not None and expected[1] == StepStatus.SUCCEEDED:
        assert (outcome.saved, outcome.confirmed) == ({"charge_id": 81}, True)


@pytest.mark.parametrize(
    ("_case", "seconds", "status", "delay"),
    [
        ("still_time", -1, StepStatus.RETRYING, 1),
        ("time_is_over", 0, StepStatus.FAILED, None),
    ],
)
def test_undo_is_repeated_until_its_time_is_over(
    attempt_of, time_travel, _case, seconds, status, delay
):
    """Counted from the time that the caller hands over: a runtime may have no step rows."""
    FakeSender.push(DOWN)
    attempt, step = attempt_of(_charge(confirm=CONFIRM, compensate=BY_CHARGE), number=50)
    began = clock.now() - timedelta(seconds=conf.get("UNDO_RETRY_SECONDS") + seconds)

    outcome = attempts.run_undo(attempt, _undo(step, saved={"charge_id": 81}), began=lambda: began)

    assert (outcome.status, outcome.delay_seconds) == (status, delay)
    assert outcome.failure == Failure("HTTP_503", ErrorCategory.UNAVAILABLE)


@pytest.mark.django_db(transaction=True)
def test_undo_by_an_action_commits_with_what_the_caller_writes(attempt_of):
    attempt, step = attempt_of(_write(compensate={"type": "action", "action": "test.write"}))
    undo = _undo(step)
    assert undo.by_action is True

    with pytest.raises(ZeroDivisionError), attempt.owned():
        assert attempts.run_undo(attempt, undo, began=_no_time).status == StepStatus.SUCCEEDED
        raise ZeroDivisionError

    assert FlowSecret.objects.filter(ciphertext="x").exists() is False
