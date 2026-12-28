"""``FlowRunWorkflow`` where the scenarios of the conformance suite cannot go: races, lost workers,
limits, and going on as a new execution. Every run here is also replayed (see ``Temporal.play``)."""

import asyncio
from collections.abc import Iterable
from datetime import UTC, timedelta
from pathlib import Path
from typing import Any

import pytest
from temporalio import workflow
from temporalio.api.enums.v1 import EventType

from flow_core import models
from flow_core.domain.semantics import steps as step_rules
from flow_temporal import messages, sizes, state
from flow_temporal.messages import SignalMessage, WaitKind, WaitResult

from .import_scan import impure_uses
from .temporal_world import (
    CANCELLED,
    PREFIX,
    Blocked,
    Finished,
    World,
    done,
    failed,
    no_database,
    not_owned,
    retry,
    steps_of,
    undo_failed,
    undone,
    worker_lost,
)
from .test_semantics import ALLOWED, FORBIDDEN, ROOT

END = {"type": "end", "outcome": "ok"}
LEAVE = {"type": "branch_end"}
UNDO = {"type": "action", "action": "back"}


def _act(next_step: str, **extra: Any) -> dict[str, Any]:
    return {"type": "action", "action": "do", "next": next_step, **extra}


def _undoable(next_step: str, **extra: Any) -> dict[str, Any]:
    return _act(next_step, compensate=UNDO, **extra)


def _nap(seconds: int, next_step: str) -> dict[str, Any]:
    return {"type": "delay", "seconds": seconds, "next": next_step}


def _wait(next_step: str = "done", **extra: Any) -> dict[str, Any]:
    return {"type": "await_signal", "signal": "go", "next": next_step, **extra}


def _flow(steps: dict[str, Any], **extra: Any) -> dict[str, Any]:
    """Starts at the first step."""
    return {"start": next(iter(steps)), "steps": {**steps, "done": END}, **extra}


def _fork(policy: str = "all", next_step: str = "done", **branches: str) -> dict[str, Any]:
    return {
        "type": "parallel",
        "branches": {name: {"start": start} for name, start in branches.items()},
        "join": {"policy": policy},
        "next": next_step,
    }


def _statuses(run: Finished) -> dict[str, str]:
    return {branch.name: branch.status for branch in run.trail.branches}


def _limited(definition: dict[str, Any], seconds: float) -> dict[str, Any]:
    return {**definition, "limits": {"deadline_seconds": seconds}}


# --------------------------------------------------------------------------- the activities


def test_activity_gets_what_it_needs_and_no_more(temporal):
    call = {
        "type": "request",
        "connector": "shop",
        "kind": "rest",
        "method": "POST",
        "path": "/x",
        "timeout_seconds": 20,
        "body": {"a": "$.vars.used.deep"},
        "retry": {"retry_when": {"var": "polled", "op": "eq", "value": 1}},
        "confirm": {"path": "/y", "query": {"b": "$.vars.asked"}, "timeout_seconds": 5},
        "compensate": {**UNDO, "with": {"c": "$.vars.undone"}},
        "next": "done",
    }
    given = {"used": {"deep": 1}, "polled": 2, "asked": 3, "undone": 4, "other": 5}

    run = temporal.play(_flow({"call": call}), vars=given)

    [sent] = [asked for asked in run.world.asked if asked.name == "send_request"]
    assert sent.queue == f"{PREFIX}requests"
    assert sent.timeout == timedelta(seconds=35)
    assert sent.fairness_key == "acme"
    del given["other"]
    assert (sent.call.vars, sent.call.attempt, sent.call.branch) == (given, 1, "")
    assert (sent.call.run_id, sent.call.scope) == (run.input.run_id, "acme")
    assert sent.call.deadline_at == run.input.deadline_at
    owners = {asked.call.owner for asked in run.world.asked}
    assert owners == {run.histories[0].run_id}
    assert [asked.name for asked in run.world.asked] == [
        "begin_run",
        "send_request",
        "finalize_run",
    ]


def test_result_is_kept_as_it_was_reported(temporal):
    world = World(a=[done(x=1).model_copy(update={"http_status": 201, "duration_ms": 7})])

    run = temporal.play(_flow({"a": _act("done")}, output={"x": "$.vars.x"}), world)

    step = run.trail.steps[0]
    assert (step.http_status, step.duration_ms, step.build, step.next_step) == (
        201,
        7,
        "b1",
        "done",
    )
    assert run.final.output == {"x": 1}


def test_detached_step_is_handed_to_a_child(temporal):
    run = temporal.play(_flow({"a": _act("done", detach=True)}))

    assert [call.step for call in run.world.calls("spawn_child")] == ["a"]
    assert run.world.calls("run_action") == []
    assert run.rows == ["a#1 SUCCEEDED", "done#1 SUCCEEDED"]


def test_child_does_only_its_step(temporal):
    flow = _flow({"a": _act("b"), "b": _act("c", detach=True), "c": _act("done")})

    run = temporal.play(flow, start_step="b", detached_step="b")

    assert run.world.calls("spawn_child") == []
    assert (run.final.status, run.final.outcome) == ("SUCCEEDED", "detached_done")
    assert run.rows == ["b#1 SUCCEEDED"]


# -------------------------------------------------------------------- retries and interruptions


def test_each_attempt_of_the_flow_has_its_number(temporal):
    run = temporal.play(_flow({"a": _act("done")}), World(a=[retry(1.5), retry(3)]))

    assert [call.attempt for call in run.world.calls("run_action")] == [1, 2, 3]
    assert run.rows[:3] == ["a#1 RETRYING HTTP_503", "a#2 RETRYING HTTP_503", "a#3 SUCCEEDED"]
    first, second, third = run.trail.steps[:3]
    assert (first.retry_delay_ms, second.retry_delay_ms) == (1500, 3000)
    assert second.at_ms - first.at_ms >= 1500
    assert third.at_ms - second.at_ms >= 3000


def test_retry_that_would_come_after_the_deadline_is_a_failure(temporal):
    run = temporal.play(_limited(_flow({"a": _act("done")}), 60), World(a=[retry(60)]))

    assert run.rows == ["a#1 FAILED HTTP_503"]
    assert (run.final.status, run.code) == ("FAILED", "HTTP_503")


@pytest.mark.parametrize(("version", "expected"), [(1, []), (2, ["a"])])
def test_cancel_ends_a_retry_delay_and_undoes_the_uncertain_attempt(temporal, version, expected):
    async def during(game):
        await game.settle()
        await game.cancel()

    world = World(a=[retry(1000, uncertain=True)])

    run = temporal.play(_flow({"a": _undoable("done")}), world, during, version=version)

    assert run.undone == expected
    assert (run.final.status, run.code) == (
        "COMPENSATED" if expected else "FAILED",
        "RUN_CANCELLED",
    )
    assert run.rows[0] == "a#1 RETRYING HTTP_503"
    last = run.histories[0].events[-1].event_time.ToDatetime(tzinfo=UTC)
    assert last < run.input.created_at + timedelta(seconds=1000)


def test_later_refusal_does_not_settle_an_uncertain_attempt(temporal):
    world = World(a=[retry(1, uncertain=True), failed("HTTP_422")])

    run = temporal.play(_flow({"a": _undoable("done")}), world)

    [call] = run.world.calls("run_compensation")
    assert (call.step, call.uncertain) == ("a", True)


def test_cancel_waits_for_the_activity_under_way(temporal):
    blocked = Blocked()

    async def during(game):
        await blocked.started.wait()
        await game.cancel()
        await game.until(lambda state: True)
        assert game.world.final is None
        blocked.release()

    run = temporal.play(
        _flow({"a": _undoable("b"), "b": _undoable("done")}), World(a=[blocked]), during
    )

    assert run.world.places() == ["a"]
    assert run.undone == ["a"]
    assert (run.code, run.final.failed_step) == ("RUN_CANCELLED", "b")


def test_cancel_that_comes_with_the_start(temporal):
    run = temporal.play(_flow({"a": _act("done")}), first=(messages.CANCEL, []))

    assert [asked.name for asked in run.world.asked] == ["begin_run", "finalize_run"]
    assert (run.final.status, run.code, run.rows) == ("FAILED", "RUN_CANCELLED", [])


def test_cancel_right_before_a_final_step(temporal):
    flow = _flow({"a": _undoable("ship"), "ship": _act("done", no_return=True, on_error="done")})

    run = temporal.play(flow, World(ship=[CANCELLED]))

    assert (run.final.status, run.code) == ("COMPENSATED", "RUN_CANCELLED")
    assert run.rows == ["a#1 SUCCEEDED", "undo a#1 SUCCEEDED"]


def test_cancel_during_the_undo_changes_nothing(temporal):
    blocked = Blocked(undo_failed(messages.UndoStatus.RETRY, delay_seconds=500))

    async def during(game):
        await blocked.started.wait()
        await game.cancel()
        blocked.release()
        await game.settle()
        assert await game.is_open()

    flow = _flow({"a": _undoable("b"), "b": _undoable("c"), "c": _act("done")})
    world = World(c=[failed()]).script("undo b", blocked)

    run = temporal.play(flow, world, during)

    assert (run.final.status, run.code) == ("COMPENSATED", "HTTP_404")
    assert run.undone == ["b", "b", "a"]
    assert run.trail.steps[4].at_ms - run.trail.steps[3].at_ms >= 500_000


def test_deadline_during_the_last_activity(temporal):
    """The step has worked, but the run is over before it reaches its end."""
    blocked = Blocked()

    async def during(game):
        await blocked.started.wait()
        await game.skip_to(60, under_way=1)
        blocked.release()

    run = temporal.play(_limited(_flow({"a": _undoable("done")}), 60), World(a=[blocked]), during)

    assert run.rows == ["a#1 SUCCEEDED", "undo a#1 SUCCEEDED"]
    assert (run.code, run.final.failed_step) == ("RUN_DEADLINE_EXCEEDED", "done")
    [asked] = run.world.calls("check_wait")
    assert (asked.kind, asked.since) == (WaitKind.DEADLINE, run.input.created_at)
    assert asked.until == run.input.deadline_at


def test_revoked_principal_is_not_routed_but_undone(temporal):
    flow = _flow({"a": _undoable("b"), "b": _act("done", on_error="done")})

    run = temporal.play(flow, World(b=[failed("PRINCIPAL_REVOKED", "FORBIDDEN")]))

    assert run.rows == ["a#1 SUCCEEDED", "undo a#1 SUCCEEDED"]
    assert (run.code, run.final.failed_step) == ("PRINCIPAL_REVOKED", "b")


# ----------------------------------------------------------------------- limits and outages


def test_deadline_is_extended_after_an_outage(temporal):
    async def extend(call):
        return WaitResult(until=call.until + timedelta(seconds=100))

    flow = _limited(_flow({"nap": _nap(150, "a"), "a": _act("w"), "w": _wait()}), 60)

    run = temporal.play(flow, World(check_wait=[extend, extend]))

    first, second, third = run.world.calls("check_wait")
    deadline = run.input.deadline_at
    assert [call.extended_seconds for call in (first, second, third)] == [0, 100, 200]
    assert [call.credited_seconds for call in (first, second, third)] == [0, 100, 200]
    assert third.until == deadline + timedelta(seconds=200)
    [action] = run.world.calls("run_action")
    assert action.deadline_at == deadline + timedelta(seconds=100)
    assert (run.code, run.final.failed_step) == ("RUN_DEADLINE_EXCEEDED", "w")


@pytest.mark.parametrize(
    ("_case", "steps", "deadline"),
    [
        ("signal", {"w": _wait(timeout_seconds=10, on_timeout="done")}, 60),
        ("deadline", {"w": _wait()}, 10),
        (
            "join",
            {
                "f": {**_fork(a="nap", b="leave"), "join": {"timeout_seconds": 10}},
                "nap": _nap(50, "leave"),
                "leave": LEAVE,
            },
            60,
        ),
    ],
)
def test_saved_cancel_wins_over_every_limit(temporal, _case, steps, deadline):
    run = temporal.play(
        _limited(_flow(steps), deadline), World(check_wait=[WaitResult(cancelled=True)])
    )

    assert (run.final.status, run.code) == ("FAILED", "RUN_CANCELLED")
    assert len(run.world.calls("check_wait")) == 1


# ------------------------------------------------------------------------------- signals


def _saving(name: str, next_step: str, **extra: Any) -> dict[str, Any]:
    return _wait(next_step, save={name: "$.response.n"}, **extra)


TWO_WAITS = _flow(
    {"one": _saving("x", "two"), "two": _saving("y", "done")},
    output={"x": "$.vars.x", "y": "$.vars.y"},
)


def test_signals_are_taken_oldest_first_and_once(temporal):
    blocked = Blocked()

    async def during(game):
        await blocked.started.wait()
        for number in (3, 1, 3, 1):
            await game.signal("go", {"n": number}, id=number)
        blocked.release()

    run = temporal.play(TWO_WAITS, World(begin_run=[blocked]), during)

    assert run.final.output == {"x": 1, "y": 3}
    assert [signal.id for signal in run.final.consumed_signals] == [1, 3]


def test_signal_that_was_taken_does_not_count_again(temporal):
    async def during(game):
        await game.settle()
        await game.signal("go", {"n": 1}, id=1)
        await game.until(lambda state: len(steps_of(state.trail)) == 1)
        await game.signal("go", {"n": 1}, id=1)
        await game.signal("go", {"n": 2}, id=2)

    run = temporal.play(TWO_WAITS, None, during)

    assert run.final.output == {"x": 1, "y": 2}


def test_signal_without_the_awaited_value_fails_the_run(temporal):
    async def during(game):
        await game.settle()
        await game.signal("go")

    run = temporal.play(TWO_WAITS, None, during)

    assert run.rows == ["one#1 FAILED SAVE_PATH_MISSING"]
    assert len(run.final.consumed_signals) == 1


TIMED = _flow(
    {"w": _saving("x", "done", timeout_seconds=60, on_timeout="late"), "late": END},
    output={"x": "$.vars.x"},
)


def _signal_during_the_check(seconds: int) -> dict[str, Any]:
    """The wait is over and the database is asked. Then a signal comes that was saved
    ``seconds`` after the start of the run."""
    blocked = Blocked(WaitResult())

    async def during(game):
        await game.settle()
        sleep = asyncio.create_task(game.env.sleep(timedelta(seconds=61)))
        await blocked.started.wait()
        saved_at = game.input.created_at + timedelta(seconds=seconds)
        await game.signal("go", {"n": 1}, saved_at=saved_at)
        blocked.release()
        await sleep

    return {"world": World(check_wait=[blocked]), "during": during}


@pytest.mark.parametrize(
    ("_case", "version", "seconds", "expected"),
    [
        ("saved_in_time", 1, 30, "w#1 SUCCEEDED"),
        ("saved_in_time", 2, 30, "w#1 SUCCEEDED"),
        ("saved_late", 1, 100, "w#1 SUCCEEDED"),
        ("saved_late", 2, 100, "w#1 TIMED_OUT"),
    ],
)
def test_signal_and_timeout_together(temporal, _case, version, seconds, expected):
    run = temporal.play(TIMED, **_signal_during_the_check(seconds), version=version)

    assert run.rows[0] == expected
    [asked] = run.world.calls("check_wait")
    assert (asked.kind, asked.signal) == (WaitKind.SIGNAL, "go")
    assert asked.until - asked.since == timedelta(seconds=60)


def test_signal_that_only_the_database_knows_wins_over_the_timeout(temporal):
    async def find(call):
        signal = SignalMessage(id=9, name="go", payload={"n": 5}, received_at=call.since)
        return WaitResult(signal=signal)

    run = temporal.play(TIMED, World(check_wait=[find]))

    assert run.final.output == {"x": 5}
    assert [signal.id for signal in run.final.consumed_signals] == [9]


def test_late_signal_is_left_for_the_next_wait(temporal):
    flow = _flow(
        {"w": _wait(timeout_seconds=60, on_timeout="again"), "again": _saving("x", "done")},
        output={"x": "$.vars.x"},
    )

    run = temporal.play(flow, **_signal_during_the_check(100))

    assert run.rows == ["w#1 TIMED_OUT", "again#1 SUCCEEDED", "done#1 SUCCEEDED"]
    assert run.final.output == {"x": 1}


# --------------------------------------------------------------------------------- forks


# ``slow`` is under way before the first branch decides the join.
LOSER = {
    "f": _fork("any", "after", y="slow", x="nap"),
    "nap": _nap(0, "leave"),
    "slow": _undoable("never"),
    "never": _act("leave"),
    "leave": LEAVE,
}


def _release_when(blocked: Blocked, rows: int):
    async def during(game):
        await blocked.started.wait()
        await game.until(lambda state: len(steps_of(state.trail)) == rows)
        assert game.world.final is None
        assert game.world.calls("run_compensation") == []
        blocked.release()

    return during


@pytest.mark.parametrize(
    ("_case", "version", "answer", "status", "expected"),
    [
        ("worked", 2, done(), "COMPENSATED", ["f:y/slow", "after"]),
        ("is_uncertain", 2, failed(uncertain=True), "COMPENSATED", ["f:y/slow", "after"]),
        ("was_refused", 2, failed(), "COMPENSATED", ["after"]),
        ("worked", 1, done(), "COMPENSATED", ["f:y/slow", "after"]),
        ("is_uncertain", 1, failed(uncertain=True), "COMPENSATED", ["after"]),
    ],
)
def test_run_waits_for_the_losing_branch_before_the_undo(
    temporal, _case, version, answer, status, expected
):
    blocked = Blocked(answer)
    flow = _flow({**LOSER, "after": _undoable("bad"), "bad": _act("done")})
    world = World(slow=[blocked], bad=[failed("HTTP_422")])
    rows = 6  # fork, nap, leave, fork, after, bad

    run = temporal.play(flow, world, _release_when(blocked, rows), version=version)

    assert (run.final.status, run.code) == (status, "HTTP_422")
    assert run.undone == expected
    assert "never" not in str(run.world.places())
    lost = "FAILED" if answer.failure else "CANCELLED"
    assert _statuses(run) == {"x": "SUCCEEDED", "y": lost}


@pytest.mark.parametrize(
    ("version", "status", "expected"),
    [(1, "FAILED", []), (2, "COMPENSATED", ["f:y/slow"])],
)
def test_version_1_decides_about_the_undo_when_the_run_fails(temporal, version, status, expected):
    """Nothing had been done at that moment. The Postgres runner ends such a run at once."""
    blocked = Blocked()
    flow = _flow({**LOSER, "after": _act("done")})
    world = World(slow=[blocked], after=[failed()])

    run = temporal.play(flow, world, _release_when(blocked, 5), version=version)

    assert (run.final.status, run.undone) == (status, expected)


def test_end_of_the_run_stands_while_a_branch_still_works(temporal):
    blocked = Blocked()

    async def during(game):
        await blocked.started.wait()
        await game.until(lambda state: len(steps_of(state.trail)) == 5)
        await game.cancel()
        assert game.world.final is None
        blocked.release()

    flow = _flow({**LOSER, "f": _fork("any", "done", y="slow", x="nap")})

    run = temporal.play(flow, World(slow=[blocked]), during)

    assert (run.final.status, run.final.outcome, run.final.failure) == ("SUCCEEDED", "ok", None)
    assert run.rows[-1] == "f:y/slow#1 SUCCEEDED"
    assert run.undone == []


def test_result_shows_a_branch_that_still_works(temporal):
    blocked = Blocked(done(late=1))
    flow = _flow({**LOSER, "f": _fork("any", "done", y="slow", x="nap")}, output={"f": "$.vars.f"})

    run = temporal.play(flow, World(slow=[blocked]), _release_when(blocked, 5))

    assert run.final.output["f"]["y"] == {"status": "running", "error_code": "", "vars": {}}


JOIN_LIMIT = {
    "f": {**_fork(a="nap", b="slow"), "join": {"timeout_seconds": 60}, "on_error": "late"},
    "nap": _nap(100, "leave"),
    "slow": _nap(100, "leave"),
    "leave": LEAVE,
    "late": {"type": "end", "outcome": "late"},
}


def test_join_timeout_is_extended_after_an_outage(temporal):
    async def extend(call):
        return WaitResult(until=call.until + timedelta(seconds=50))

    run = temporal.play(_flow(JOIN_LIMIT), World(check_wait=[extend]))

    assert run.final.outcome == "ok"
    [asked] = run.world.calls("check_wait")
    assert (asked.kind, asked.until - asked.since) == (WaitKind.JOIN, timedelta(seconds=60))


def test_time_given_to_a_join_is_not_credited_to_the_deadline(temporal):
    """Both limits lost the same outage, so each is given it back. Together they count towards
    the 24 hours of the run."""

    async def extend(call):
        return WaitResult(until=call.until + timedelta(seconds=50))

    flow = _limited(_flow(JOIN_LIMIT), 80)

    run = temporal.play(flow, World(check_wait=[extend, extend]))

    assert run.final.outcome == "ok"
    asked = [
        (call.kind, call.extended_seconds, call.credited_seconds)
        for call in run.world.calls("check_wait")
    ]
    assert asked == [(WaitKind.JOIN, 0, 0), (WaitKind.DEADLINE, 50, 0)]


def test_join_that_is_decided_while_the_database_is_asked(temporal):
    check, slow = Blocked(WaitResult()), Blocked()
    steps = {
        "f": {**_fork(a="slow", b="leave"), "join": {"timeout_seconds": 60}},
        "slow": _act("leave"),
        "leave": LEAVE,
    }

    async def during(game):
        await slow.started.wait()
        await game.skip_to(61, under_way=1)
        await check.started.wait()
        slow.release()
        await game.until(lambda state: len(steps_of(state.trail)) == 4)
        check.release()

    run = temporal.play(_flow(steps), World(check_wait=[check], slow=[slow]), during)

    assert run.final.status == "SUCCEEDED"
    assert run.rows[-2:] == ["f#1 SUCCEEDED", "done#1 SUCCEEDED"]


def test_deadline_stops_the_branches(temporal):
    """One works, one sleeps. The working one is awaited and then fails, as on Postgres."""
    blocked = Blocked()
    steps = {
        "f": _fork(x="slow", y="nap"),
        "slow": _undoable("never"),
        "never": _act("leave"),
        "nap": _nap(100, "leave"),
        "leave": LEAVE,
    }

    async def during(game):
        await blocked.started.wait()
        await game.skip_to(60, under_way=1)
        await game.until(lambda state: len(state.open) == 1)
        blocked.release()

    run = temporal.play(_limited(_flow(steps), 60), World(slow=[blocked]), during)

    assert (run.code, run.final.failed_step, run.undone) == (
        "RUN_DEADLINE_EXCEEDED",
        "f",
        ["f:x/slow"],
    )
    ended = [(item.name, item.status, item.error_code) for item in run.trail.branches]
    assert ended == [("x", "FAILED", "RUN_DEADLINE_EXCEEDED"), ("y", "CANCELLED", "")]


def test_branch_waits_until_it_is_known_whether_the_run_is_over(temporal):
    """Its timer and the deadline fall together. The deadline is extended, so it goes on."""
    check = Blocked()
    steps = {"f": _fork(x="nap", y="leave"), "nap": _nap(60, "a"), "a": _act("leave")}

    async def extend(call):
        await check(call)
        return WaitResult(until=call.until + timedelta(seconds=100))

    async def during(game):
        await game.settle()
        sleep = asyncio.create_task(game.env.sleep(timedelta(seconds=61)))
        await check.started.wait()
        [nap] = [step for step in steps_of((await game.state()).trail) if step.step == "nap"]
        wakes = game.input.created_at + timedelta(milliseconds=nap.at_ms + 60_050)
        while await game.now() < wakes:
            await asyncio.sleep(0.01)
        await game.until(lambda state: True)
        assert game.world.places() == []
        check.release()
        await sleep

    flow = _limited(_flow({**steps, "leave": LEAVE}), 60)

    run = temporal.play(flow, World(check_wait=[extend]), during)

    assert run.world.places() == ["f:x/a"]
    assert run.final.status == "SUCCEEDED"


EACH = {
    "each": {
        "type": "for_each",
        "items": "$.input.ids",
        "item_var": "item",
        "max_items": 9,
        "concurrency": 2,
        "body": {"start": "a"},
        "next": "done",
    },
    "a": _act("leave", **{"with": {"id": "$.vars.item"}}),
    "leave": LEAVE,
}


def test_loop_keeps_to_its_concurrency(temporal):
    first, second = Blocked(), Blocked()

    async def during(game):
        await first.started.wait()
        await second.started.wait()
        assert sorted(game.world.places()) == ["each:0/a", "each:1/a"]
        second.release()
        await game.until(lambda state: len(game.world.places()) == 4)
        first.release()

    world = World().script("each:0/a", first).script("each:1/a", second)

    run = temporal.play(_flow(EACH), world, during, input={"ids": [10, 11, 12, 13]})

    items = [call.vars["item"] for call in run.world.calls("run_action")]
    assert sorted(items) == [10, 11, 12, 13]


def test_items_behind_a_failure_never_start(temporal):
    world = World().script("each:0/a", failed())

    run = temporal.play(_flow(EACH), world, input={"ids": [10, 11, 12, 13]})

    assert "each:3/a" not in run.world.places()
    assert _statuses(run)["3"] == "CANCELLED"
    assert run.code == "HTTP_404"


def test_undo_uses_the_variables_of_the_branch(temporal):
    steps = {**EACH, "a": {**EACH["a"], "compensate": {**UNDO, "with": {"id": "$.vars.item"}}}}
    steps["each"] = {**EACH["each"], "next": "bad", "concurrency": 1}
    steps["bad"] = _act("done")

    run = temporal.play(_flow(steps), World(bad=[failed()]), input={"ids": [10, 11]})

    undos = [(call.branch, call.vars) for call in run.world.calls("run_compensation")]
    assert undos == [("each:1", {"item": 11}), ("each:0", {"item": 10})]


# ---------------------------------------------------------------------------------- undo


def test_question_and_undo_follow_the_answers(temporal):
    """The question fails once for now and is answered. Then the undo has all its attempts."""
    again = messages.UndoStatus.RETRY
    world = World(a=[failed(uncertain=True)]).script(
        "undo a",
        undo_failed(again, kind="CONFIRM", delay_seconds=5),
        undone(kind="CONFIRM", saved={"id": 81, "other": 1}),
        undo_failed(again, delay_seconds=7),
    )
    step = _act("done", compensate={**UNDO, "with": {"id": "$.vars.id"}})

    run = temporal.play(_flow({"a": step}), world)

    calls = run.world.calls("run_compensation")
    assert [(call.attempt, call.uncertain, call.saved) for call in calls] == [
        (1, True, {}),
        (2, True, {}),
        (1, False, {"id": 81}),
        (2, False, {"id": 81}),
    ]
    assert run.rows == [
        "a#1 FAILED HTTP_404",
        "confirm a#1 RETRYING HTTP_422",
        "confirm a#2 SUCCEEDED",
        "undo a#1 RETRYING HTTP_422",
        "undo a#2 SUCCEEDED",
    ]
    times = [step.at_ms for step in run.trail.steps]

    def ms(at):
        return at and round((at - run.input.created_at).total_seconds() * 1000)

    assert [ms(call.confirm_began_at) for call in calls] == [None, times[1], times[1], times[1]]
    assert [ms(call.undo_began_at) for call in calls] == [None, None, None, times[3]]


def test_result_that_is_found_between_two_undos_uses_up_no_attempts(temporal):
    world = World(a=[failed(uncertain=True)]).script(
        "undo a",
        undo_failed(messages.UndoStatus.RETRY, delay_seconds=5),
        undone(kind="CONFIRM", starts_over=False),
    )

    run = temporal.play(_flow({"a": _undoable("done")}), world)

    assert run.rows[1:] == [
        "undo a#1 RETRYING HTTP_422",
        "confirm a#2 SUCCEEDED",
        "undo a#2 SUCCEEDED",
    ]


def test_undo_stops_at_the_first_that_fails(temporal):
    flow = _flow({"a": _undoable("b"), "b": _undoable("c"), "c": _act("done")})
    world = World(c=[failed()]).script("undo b", undo_failed())

    run = temporal.play(flow, world)

    assert run.undone == ["b"]
    assert (run.final.status, run.code) == ("COMPENSATION_FAILED", "HTTP_404")
    assert run.final.needs_attention is True


def test_undo_of_a_request_has_its_own_queue_and_time(temporal):
    undo = {"type": "request", "connector": "shop", "kind": "rest", "method": "POST"}
    step = _act("bad", compensate={**undo, "path": "/x", "timeout_seconds": 30})

    world = World(bad=[failed()]).script("undo a", undone(http_status=204, duration_ms=3))

    run = temporal.play(_flow({"a": step, "bad": _act("done")}), world)

    assert (run.trail.steps[-1].http_status, run.trail.steps[-1].duration_ms) == (204, 3)
    [asked] = [item for item in run.world.asked if item.name == "run_compensation"]
    assert (asked.queue, asked.timeout) == (f"{PREFIX}requests", timedelta(seconds=40))


# ------------------------------------------------------------- lost workers and the database


def test_lost_step_is_settled_after_six_tries(temporal):
    flow = _flow({"a": _undoable("bad", save={"x": "$.response.x"}), "bad": _act("done")})
    world = World(a=[worker_lost()] * 6, resolve_step=[done(x=1)], bad=[failed()])

    run = temporal.play(flow, world)

    assert run.world.places() == ["a"] * 6 + ["bad"]
    [settled] = run.world.calls("resolve_step")
    assert (settled.step, settled.attempt) == ("a", 1)
    assert run.rows[0] == "a#1 SUCCEEDED"
    assert run.undone == ["a"]


def test_step_that_cannot_be_settled_fails_and_can_be_routed(temporal):
    flow = _flow({"a": _act("done", on_error={"RUN_ABANDONED": "other"}), "other": END})

    run = temporal.play(flow, World(a=[worker_lost()] * 6))

    assert run.rows == ["a#1 FAILED RUN_ABANDONED", "other#1 SUCCEEDED"]


def test_missing_database_is_waited_for_without_end(temporal):
    """More often than six times, and it uses up no attempt of the flow."""
    run = temporal.play(_flow({"a": _act("done")}), World(a=[no_database()] * 9))

    assert [call.attempt for call in run.world.calls("run_action")] == [1] * 10
    assert run.world.calls("resolve_step") == []
    assert run.rows[0] == "a#1 SUCCEEDED"


@pytest.mark.parametrize("name", ["begin_run", "check_wait", "finalize_run"])
def test_other_activities_wait_for_the_database_too(temporal, name):
    run = temporal.play(TIMED, World().script(name, *[no_database()] * 9))

    assert (run.final.status, run.rows[0]) == ("SUCCEEDED", "w#1 TIMED_OUT")
    assert len(run.world.calls(name)) == 10


def test_undo_whose_worker_is_always_lost_needs_a_person(temporal):
    flow = _flow({"a": _undoable("bad"), "bad": _act("done")})
    world = World(bad=[failed()]).script("undo a", *[worker_lost()] * 6)

    run = temporal.play(flow, world)

    assert run.rows[-1] == "undo a#1 FAILED RUN_ABANDONED"
    assert (run.final.status, run.final.needs_attention) == ("COMPENSATION_FAILED", True)
    [settled] = run.world.calls("resolve_step")
    assert (settled.step, settled.attempt, settled.kind) == ("a", 1, "COMPENSATION")


def test_undo_that_was_done_before_its_worker_was_lost_counts(temporal):
    flow = _flow({"a": _undoable("b"), "b": _undoable("bad"), "bad": _act("done")})
    world = World(bad=[failed()], resolve_step=[done()])
    world.script("undo b", *[worker_lost()] * 6)

    run = temporal.play(flow, world)

    assert run.rows[-2:] == ["undo b#1 SUCCEEDED", "undo a#1 SUCCEEDED"]
    assert run.trail.steps[-2].build == "b1"
    assert run.final.status == "COMPENSATED"


def test_lost_undo_by_a_request_is_not_settled(temporal):
    """Only an action writes a receipt when it undoes a step."""
    undo = {"type": "request", "connector": "shop", "kind": "rest", "method": "POST", "path": "/x"}
    world = World(bad=[failed()]).script("undo a", *[worker_lost()] * 6)

    run = temporal.play(_flow({"a": _act("bad", compensate=undo), "bad": _act("done")}), world)

    assert run.world.calls("resolve_step") == []
    assert (run.final.status, run.final.needs_attention) == ("COMPENSATION_FAILED", True)


@pytest.mark.parametrize(
    "name", ["begin_run", "a", "resolve_step", "check_wait", "bad", "undo a", "finalize_run"]
)
def test_run_that_ended_elsewhere_stops_quietly(temporal, name):
    flow = _flow(
        {
            "w": _wait(timeout_seconds=5, on_timeout="a"),
            "a": _undoable("lost"),
            "lost": _act("bad", on_error="bad"),
            "bad": _act("done"),
        }
    )
    world = World(lost=[worker_lost()] * 6)
    world.script(name, not_owned())
    world.script("bad", failed())

    run = temporal.play(flow, world)

    assert run.final is None
    last = run.world.asked[-1]
    assert name.split()[-1] in (last.name, getattr(last.call, "step", None))


def test_branch_that_lost_the_run_stops_the_others(temporal):
    blocked = Blocked()
    steps = {
        "f": _fork(x="slow", y="a"),
        "slow": _act("never"),
        "never": _act("leave"),
        "a": _act("leave"),
        "leave": LEAVE,
    }

    async def during(game):
        await blocked.started.wait()
        await game.until(lambda state: [item.step for item in state.open] == ["f", "slow"])
        assert await game.is_open()
        blocked.release()

    run = temporal.play(_flow(steps), World(slow=[blocked], a=[not_owned()]), during)

    assert run.final is None
    assert sorted(run.world.places()) == ["f:x/slow", "f:y/a"]


def test_mistake_in_a_branch_does_not_end_the_run(temporal, monkeypatch):
    """Its worker can be corrected, and then the run goes on."""
    calculate = {"type": "compute", "set": {"n": "1 + 1"}, "next": "leave"}
    steps = {"f": _fork(x="a", y="leave"), "a": calculate, "leave": LEAVE}
    compute, mistakes = step_rules.compute, [RuntimeError()]

    def corrected_after_one_mistake(*args):
        if mistakes:
            raise mistakes.pop()
        return compute(*args)

    monkeypatch.setattr(step_rules, "compute", corrected_after_one_mistake)

    run = temporal.play(_flow(steps))

    kinds = [event.event_type for event in run.histories[0].events]
    assert kinds.count(EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED) == 1
    assert _statuses(run) == {"x": "SUCCEEDED", "y": "SUCCEEDED"}
    assert run.final.status == "SUCCEEDED"


# -------------------------------------------------------------------------------- sizes


def test_step_with_a_large_input_does_not_run(temporal):
    step = _act("done", **{"with": {"x": "$.vars.big"}}, on_error="other")
    big = "x" * (256 * 1024)

    run = temporal.play(_flow({"a": step, "other": END}), vars={"big": big})

    assert run.world.calls("run_action") == []
    assert run.rows == ["a#1 FAILED PAYLOAD_TOO_LARGE", "other#1 SUCCEEDED"]


@pytest.mark.parametrize("version", [1, 2])
def test_step_with_a_large_result_is_undone(temporal, version):
    """It did take effect. Its undo gets the values it needs, and only those."""
    step = _act("done", compensate={**UNDO, "with": {"id": "$.vars.id"}})
    world = World(a=[done(id=7, big="x" * (256 * 1024))])

    run = temporal.play(_flow({"a": step}), world, version=version)

    assert run.rows == ["a#1 FAILED PAYLOAD_TOO_LARGE", "undo a#1 SUCCEEDED"]
    [call] = run.world.calls("run_compensation")
    assert (call.saved, call.uncertain) == ({"id": 7}, False)


def test_state_is_limited(temporal):
    """Each result is small enough, but together they are not."""
    part = "x" * (200 * 1024)
    steps = {f"s{n}": _act(f"s{n + 1}" if n < 5 else "done") for n in range(6)}
    world = World(**{f"s{n}": [done(**{f"v{n}": part})] for n in range(6)})

    run = temporal.play(_flow(steps), world)

    assert run.rows[-1] == "s5#1 FAILED PAYLOAD_TOO_LARGE"
    assert run.code == "PAYLOAD_TOO_LARGE"


def test_fork_is_limited(temporal, monkeypatch):
    monkeypatch.setattr(sizes, "MAX_FORK_BYTES", 3000)
    steps = {
        "f": _fork("all_settled", x="a", y="leave"),
        "a": _act("b"),
        "b": _act("leave"),
        "leave": LEAVE,
    }

    run = temporal.play(_flow(steps), World(a=[done(v="x" * 2900)]))

    assert run.world.places() == ["f:x/a"]
    assert "f:x/b#1 FAILED PAYLOAD_TOO_LARGE" in run.rows


def test_large_output_fails_the_run(temporal):
    flow = _flow({"nap": _nap(0, "done")}, output={"x": "$.vars.big"})

    run = temporal.play(flow, vars={"big": "x" * (256 * 1024)})

    assert run.rows == ["nap#1 SUCCEEDED", "done#1 FAILED PAYLOAD_TOO_LARGE"]
    assert (run.final.status, run.final.output) == ("FAILED", {})


# ---------------------------------------------------------------------- continue as new


LONG = _flow(
    {
        "f": _fork("any", "b", x="in_x", y="nap"),
        "in_x": _undoable("leave"),
        "nap": _nap(5000, "leave"),
        "leave": LEAVE,
        "b": _undoable("rest"),
        "rest": _nap(100, "w"),
        "w": _saving("n", "c"),
        "c": _undoable("bad", **{"with": {"n": "$.vars.n"}}),
        "bad": _act("done"),
    }
)


def _long_world() -> World:
    return World(b=[retry(10), retry(10)], bad=[failed("HTTP_422")]).script(
        "undo b", *[undo_failed(messages.UndoStatus.RETRY, delay_seconds=300)] * 3
    )


async def _send_go(game) -> None:
    await game.advance_to(200)
    await game.signal("go", {"n": 4})


def _without_times(steps: Iterable[Any]) -> list[tuple]:
    return [
        (item.step, item.branch, item.kind, item.attempt, item.status, item.error_code)
        + (item.next_step, item.retry_delay_ms, item.build)
        for item in steps
    ]


def test_run_that_continued_as_new_is_like_one_that_did_not(temporal, monkeypatch):
    whole = temporal.play(LONG, _long_world(), _send_go)
    monkeypatch.setattr(sizes, "MAX_EVENTS", 8)

    parts = temporal.play(LONG, _long_world(), _send_go)

    assert len(whole.histories) == 1
    assert len(parts.histories) >= 5
    assert whole.final.status == parts.final.status == "COMPENSATED"
    assert whole.undone == parts.undone == ["c", "b", "b", "b", "b", "f:x/in_x"]
    assert _without_times(whole.trail.steps) == _without_times(parts.trail.steps)
    assert _statuses(whole) == _statuses(parts)
    assert [call.vars for call in parts.world.calls("run_action")][-2:] == [{"n": 4}, {}]
    assert len(parts.final.consumed_signals) == 1
    assert len(parts.world.calls("begin_run")) == 1
    assert {item.call.owner for item in parts.world.asked} == {parts.histories[0].run_id}


def test_open_fork_does_not_continue_as_new(temporal, monkeypatch):
    monkeypatch.setattr(sizes, "MAX_EVENTS", 4)
    steps = {**EACH, "each": {**EACH["each"], "next": "b"}, "b": _act("done")}

    run = temporal.play(_flow(steps), input={"ids": [1, 2, 3, 4, 5]})

    assert run.world.places().count("b") == 1
    assert run.final.status == "SUCCEEDED"
    for history in run.histories:
        names = [event.WhichOneof("attributes") for event in history.events]
        started = names.count("activity_task_scheduled_event_attributes")
        assert started == names.count("activity_task_completed_event_attributes")


def test_no_signal_is_lost_while_the_run_continues_as_new(temporal, monkeypatch):
    monkeypatch.setattr(sizes, "MAX_EVENTS", 6)
    count = 25
    steps = {
        f"w{n}": _saving(f"v{n}", f"w{n + 1}" if n < count else "done") for n in range(1, count + 1)
    }
    output = {f"v{n}": f"$.vars.v{n}" for n in range(1, count + 1)}

    async def during(game):
        for n in range(1, count + 1):
            await game.signal("go", {"n": n}, id=n)
            if n % 3 == 0:
                await game.signal("go", {"n": n}, id=n)

    run = temporal.play(_flow(steps, output=output), None, during)

    assert len(run.histories) >= 2
    assert run.final.output == {f"v{n}": n for n in range(1, count + 1)}
    assert [signal.id for signal in run.final.consumed_signals] == list(range(1, count + 1))


def test_flood_of_signals_during_a_wait_continues_as_new(temporal, monkeypatch):
    """The wait keeps its limit: it counts from its own beginning."""
    monkeypatch.setattr(sizes, "MAX_EVENTS", 10)

    async def during(game):
        await game.settle()
        for _ in range(20):
            await game.signal("other")
        await game.advance_to(30)

    run = temporal.play(TIMED, None, during)

    assert len(run.histories) >= 2
    [asked] = run.world.calls("check_wait")
    assert asked.until - asked.since == timedelta(seconds=60)
    assert asked.seen_signals == tuple(range(1, 21))
    assert 60_000 <= run.trail.steps[0].at_ms < 65_000


# --------------------------------------------------------------------------------- query


def test_state_before_the_first_activity_has_ended(temporal):
    blocked = Blocked()

    async def during(game):
        found = await game.state()
        assert (steps_of(found.trail), found.open) == ((), ())
        blocked.release()

    temporal.play(_flow({"a": _act("done")}), World(begin_run=[blocked]), during)


def test_state_shows_every_open_step(temporal):
    blocked = Blocked()
    steps = {
        "f": _fork(x="a", y="b", z="nap"),
        "a": _act("leave"),
        "b": _act("leave"),
        "nap": _nap(100, "leave"),
        "leave": LEAVE,
    }
    seen = []

    async def during(game):
        await blocked.started.wait()
        found = await game.until(
            lambda state: (
                sorted(item.status for item in state.open)
                == ["RETRYING", "RUNNING", "WAITING", "WAITING"]
            )
        )
        seen.extend((item.step, item.branch, item.status, item.attempt) for item in found.open)
        assert all(0 <= item.since_ms < 10_000 for item in found.open)
        blocked.release()

    temporal.play(_flow(steps), World(a=[blocked], b=[retry(50)]), during)

    assert seen == [
        ("f", "", "WAITING", 1),
        ("a", "f:x", "RUNNING", 1),
        ("b", "f:y", "RETRYING", 2),
        ("nap", "f:z", "WAITING", 1),
    ]


# -------------------------------------------------------------------------- the modules


def test_statuses_are_those_of_the_models():
    assert {str(item) for item in state.BranchStatus} == set(models.BranchStatus.values)
    assert {str(item) for item in state.RunEnd} == set(models.TERMINAL_RUN_STATUSES)
    skipped = {models.StepStatus.SKIPPED.value}
    assert {str(item) for item in state.AttemptStatus} | skipped == set(models.StepStatus.values)
    assert {state.COMPENSATION, state.CONFIRM} < set(models.StepKind.values)


def test_modules_that_the_sandbox_lets_through_are_pure():
    modules = [f"flow_temporal.{name}" for name in ("messages", "calls", "sizes", "state")]
    allowed = (*ALLOWED, "base64", "hashlib", "pydantic_core.to_json")
    follow = ("flow_common", "flow_core", "flow_temporal")

    found = impure_uses(
        modules, allowed=allowed, forbidden=FORBIDDEN, follow=follow, roots=[Path(ROOT)]
    )

    assert found == []


def test_error_codes_with_values_are_not_recorded(temporal):
    run = temporal.play(_flow({"a": _act("done")}), World(a=[failed("no stock for Ann")]))

    assert run.rows == ["a#1 FAILED NOT_A_CODE"]


def test_scope_that_is_too_long_for_a_fairness_key(temporal):
    run = temporal.play(_flow({"a": _act("done")}), scope="s" * 100)

    keys = {asked.fairness_key for asked in run.world.asked}
    assert [len(key) for key in keys] == [64]


# ------------------------------------------------------------- what is carried into a new execution


def _continued_bytes(run: Finished) -> list[int]:
    """The size of the input of each execution after the first."""
    return [
        len(history.events[0].workflow_execution_started_event_attributes.input.payloads[0].data)
        for history in run.histories[1:]
    ]


@pytest.mark.parametrize("how", ["cancel", "deadline"])
def test_fork_that_was_left_keeps_no_copy_of_the_variables(temporal, monkeypatch, how):
    monkeypatch.setattr(sizes, "MAX_EVENTS", 8)
    each = {**EACH["each"], "max_items": 20, "body": {"start": "w"}}
    flow = _flow({"first": _undoable("each"), "each": each, "w": _wait("leave"), "leave": LEAVE})

    async def during(game):
        await game.settle()
        await (game.cancel() if how == "cancel" else game.advance_to(61))

    run = temporal.play(
        _limited(flow, 60 if how == "deadline" else 3600),
        during=during,
        input={"ids": list(range(20))},
        vars={"big": "x" * 150_000},
    )

    assert run.final.status == "COMPENSATED"
    assert run.histories[1:], "did not continue as new"
    assert max(_continued_bytes(run)) < 400_000


def test_variables_are_carried_once(temporal, monkeypatch):
    monkeypatch.setattr(sizes, "MAX_EVENTS", 5)
    flow = _flow({"a": _act("b"), "b": _act("c"), "c": _act("done")})

    run = temporal.play(flow, vars={"big": "x" * 150_000})

    assert run.histories[1:]
    assert max(_continued_bytes(run)) < 200_000


def test_continues_as_new_when_the_server_asks(temporal, monkeypatch):
    monkeypatch.setattr(
        workflow.Info,
        "is_continue_as_new_suggested",
        lambda info: info.run_id == info.first_execution_run_id,
    )

    run = temporal.play(_flow({"a": _act("b"), "b": _act("done")}))

    assert len(run.histories) == 2
    assert run.world.places() == ["a", "b"]


def test_signal_payload_above_the_limit_fails_the_step(temporal):
    async def during(game):
        await game.settle()
        await game.signal("go", {"x": "y" * 300_000})

    run = temporal.play(_flow({"w": _wait()}), during=during)

    assert (run.final.status, run.code) == ("FAILED", "PAYLOAD_TOO_LARGE")


# ------------------------------------------------------ cancel and deadline while there is no database


def _away() -> Blocked:
    return Blocked(no_database())


@pytest.mark.parametrize("forked", [False, True])
def test_cancel_ends_the_wait_for_the_database(temporal, forked):
    first = _away()
    steps = {"a": _undoable("done")}
    if forked:
        steps = {"f": _fork(a="a", b="leave"), "a": _undoable("leave"), "leave": LEAVE}

    async def during(game):
        await first.started.wait()
        await game.cancel()
        first.release()

    run = temporal.play(_flow(steps), World(a=[first, *[no_database()] * 8]), during)

    assert run.code == "RUN_CANCELLED"
    assert run.world.places().count("f:a/a" if forked else "a") == 1
    assert len(run.world.calls("resolve_step")) == 1
    assert run.undone == []


@pytest.mark.parametrize("forked", [False, True])
def test_deadline_ends_the_wait_for_the_database(temporal, forked):
    steps = {"a": _act("done")}
    if forked:
        steps = {"f": _fork(a="a", b="leave"), "a": _act("leave"), "leave": LEAVE}

    run = temporal.play(_limited(_flow(steps), 30), World(a=[no_database()] * 9))

    assert run.code == "RUN_DEADLINE_EXCEEDED"
    # At 0, 1, 3, 7 and 15 seconds. The next pause reaches the deadline.
    assert run.world.places().count("f:a/a" if forked else "a") == 5
    assert len(run.world.calls("resolve_step")) == 1
    # The pause ends at the deadline by its own timer. To cancel that timer just as it fires is a
    # race that the time-skipping test server cannot handle.
    events = [event for history in run.histories for event in history.events]
    assert not [e for e in events if e.HasField("timer_canceled_event_attributes")]


@pytest.mark.parametrize(
    ("settled", "row", "undone"),
    [
        (done(), "a#1 SUCCEEDED", ["a"]),
        (
            failed("REQUEST_OUTCOME_UNKNOWN", "UNAVAILABLE", uncertain=True),
            "a#1 FAILED REQUEST_OUTCOME_UNKNOWN",
            ["a"],
        ),
    ],
)
def test_effect_that_is_found_after_the_cancel_is_undone(temporal, settled, row, undone):
    first = _away()

    async def during(game):
        await first.started.wait()
        await game.cancel()
        first.release()

    world = World(a=[first], resolve_step=[settled])

    run = temporal.play(_flow({"a": _undoable("done")}), world, during)

    assert (run.code, run.rows[0]) == ("RUN_CANCELLED", row)
    assert run.undone == undone


@pytest.mark.parametrize("pause", ["delay", "retry"])
def test_cancel_ends_a_fork_whose_branches_are_paused(temporal, pause):
    first = _nap(600, "leave") if pause == "delay" else _act("leave")
    steps = {"f": _fork(a="a", b="b"), "a": first, "b": _nap(600, "leave"), "leave": LEAVE}
    world = World(a=[retry(600)]) if pause == "retry" else World()

    async def during(game):
        await game.settle()
        await game.cancel()

    run = temporal.play(_flow(steps), world, during)

    assert run.code == "RUN_CANCELLED"
    assert _statuses(run) == {"a": "CANCELLED", "b": "CANCELLED"}
