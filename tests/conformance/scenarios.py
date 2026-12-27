"""What a flow does today, written out by hand. A change here is a change for flow authors."""

from typing import Any

from ..fakes import json_response
from .harness import Cancel, Result, Scenario, Signal, StillWaiting, Wait

END = {"type": "end", "outcome": "ok"}
LEAVE = {"type": "branch_end"}
OK = json_response(200, {"v": 1})
OK_2 = json_response(200, {"v": 2})
MISSING = json_response(404, {})
DOWN = json_response(503, {})


def _flow(start: str, steps: dict[str, Any], **extra: Any) -> dict[str, Any]:
    return {"start": start, "steps": steps, **extra}


def _call(name: str, next_step: str, **extra: Any) -> dict[str, Any]:
    return {
        "type": "request",
        "connector": "shop",
        "kind": "rest",
        "method": "GET",
        "path": f"/api/{name}",
        "next": next_step,
        **extra,
    }


def _reserve(sku: str, next_step: str, **extra: Any) -> dict[str, Any]:
    """Reserves ``sku`` and gives it back when the run is undone."""
    return {
        "type": "action",
        "action": "test.reserve",
        "with": {"sku": sku, "quantity": 1},
        "compensate": {
            "type": "action",
            "action": "test.release",
            "with": {"reservation_id": f"res-{sku}"},
        },
        "next": next_step,
        **extra,
    }


def _wait_for_approval(**extra: Any) -> dict[str, Any]:
    wait = {
        "type": "await_signal",
        "signal": "approval",
        "payload": {"fields": [{"name": "by", "type": "string", "required": True}]},
        "save": {"by": "$.response.by"},
        "next": "done",
        **extra,
    }
    steps = {"wait": wait, "done": END}
    if "on_timeout" in extra:
        steps[extra["on_timeout"]] = {"type": "end", "outcome": "late"}
    return _flow("wait", steps, output={"by": "$.vars.by"})


def _fork(branches: str, join: dict[str, Any], **naps: int) -> dict[str, Any]:
    """Each letter of ``branches`` is a branch that sleeps and then makes one request.

    The first sleeps 10 seconds, the second 20 and so on, unless ``naps`` says otherwise. So the
    flow itself decides who finishes first, not the order in which a runtime starts branches."""
    steps: dict[str, Any] = {
        "fork": {
            "type": "parallel",
            "branches": {name: {"start": f"nap_{name}"} for name in branches},
            "join": join,
            "next": "done",
        },
        "done": END,
    }
    for index, name in enumerate(branches, start=1):
        seconds = naps.get(name, 10 * index)
        steps[f"nap_{name}"] = {"type": "delay", "seconds": seconds, "next": name}
        steps[name] = _call(name, f"end_{name}", save={"got": "$.response.body.v"})
        steps[f"end_{name}"] = LEAVE
    return _flow("fork", steps, output={"fork": "$.vars.fork"})


def _join_result(error_code: str = "", output: Any = None, **branches: str) -> Result:
    """``branches`` says how far each branch came: it only slept, or its request answered."""
    spans = ["fork#0 FORKED"]
    effects = []
    for name, came_to in branches.items():
        spans.append(f"fork:{name}/nap_{name}#1 SUCCEEDED")
        if came_to != "slept":
            effects.append(f"GET /api/{name}")
        if came_to == "answered":
            spans += [f"fork:{name}/{name}#1 SUCCEEDED", f"fork:{name}/end_{name}#1 SUCCEEDED"]
        elif came_to == "failed":
            spans.append(f"fork:{name}/{name}#1 FAILED HTTP_404")
    if error_code:
        spans += [f"fork#1 FAILED {error_code}", f"run FAILED {error_code}"]
    else:
        spans += ["fork#1 SUCCEEDED", "done#1 SUCCEEDED", "run SUCCEEDED"]
    return Result(
        status="FAILED" if error_code else "SUCCEEDED",
        outcome="" if error_code else "ok",
        error_code=error_code,
        output={"fork": output} if output else {},
        steps=tuple(span.split("#")[0] for span in spans if not span.startswith("run ")),
        spans=tuple(spans),
        effects=tuple(effects),
    )


def _branch(status: str, error_code: str = "", **saved: Any) -> dict[str, Any]:
    return {"status": status, "error_code": error_code, "vars": saved}


CHOOSE = _flow(
    "choose",
    {
        "choose": {
            "type": "decision",
            "cases": [{"when": {"ref": "$.input.size", "op": "eq", "value": "big"}, "goto": "big"}],
            "default": "small",
        },
        "big": {"type": "end", "outcome": "big"},
        "small": {"type": "end", "outcome": "small"},
    },
    input={"fields": [{"name": "size", "type": "string", "required": True}]},
)

STEP_TYPES = [
    Scenario(
        "action",
        _flow(
            "hold",
            {"hold": _reserve("a", "done", save={"id": "$.response.reservation_id"}), "done": END},
            output={"id": "$.vars.id"},
        ),
        Result(
            status="SUCCEEDED",
            outcome="ok",
            output={"id": "res-a"},
            steps=("hold", "done"),
            spans=("hold#1 SUCCEEDED", "done#1 SUCCEEDED", "run SUCCEEDED"),
            effects=("reserve a",),
        ),
    ),
    Scenario(
        "request",
        _flow(
            "call",
            {"call": _call("call", "done", save={"v": "$.response.body.v"}), "done": END},
            output={"v": "$.vars.v"},
        ),
        Result(
            status="SUCCEEDED",
            outcome="ok",
            output={"v": 1},
            steps=("call", "done"),
            spans=("call#1 SUCCEEDED", "done#1 SUCCEEDED", "run SUCCEEDED"),
            effects=("GET /api/call",),
        ),
        responses={"call": (OK,)},
    ),
    Scenario(
        "publish",
        _flow(
            "tell",
            {
                "tell": {
                    "type": "publish",
                    "topic": "orders.events",
                    "key": "$.input.order",
                    "payload": {"kind": "created"},
                    "next": "done",
                },
                "done": END,
            },
            input={"fields": [{"name": "order", "type": "string", "required": True}]},
        ),
        Result(
            status="SUCCEEDED",
            outcome="ok",
            steps=("tell", "done"),
            spans=("tell#1 SUCCEEDED", "done#1 SUCCEEDED", "run SUCCEEDED"),
            effects=('orders.events o-1 {"kind": "created"}',),
        ),
        input={"order": "o-1"},
    ),
    Scenario(
        "decision_takes_the_matching_case",
        CHOOSE,
        Result(
            status="SUCCEEDED",
            outcome="big",
            steps=("choose", "big"),
            spans=("choose#1 SUCCEEDED", "big#1 SUCCEEDED", "run SUCCEEDED"),
        ),
        input={"size": "big"},
    ),
    Scenario(
        "decision_takes_the_default",
        CHOOSE,
        Result(
            status="SUCCEEDED",
            outcome="small",
            steps=("choose", "small"),
            spans=("choose#1 SUCCEEDED", "small#1 SUCCEEDED", "run SUCCEEDED"),
        ),
        input={"size": "tiny"},
    ),
    Scenario(
        "compute",
        _flow(
            "sum",
            {
                "sum": {"type": "compute", "set": {"total": "price * 2"}, "next": "done"},
                "done": END,
            },
            input={"fields": [{"name": "price", "type": "integer", "required": True}]},
            output={"total": "$.vars.total"},
        ),
        Result(
            status="SUCCEEDED",
            outcome="ok",
            output={"total": 42},
            steps=("sum", "done"),
            spans=("sum#1 SUCCEEDED", "done#1 SUCCEEDED", "run SUCCEEDED"),
        ),
        input={"price": 21},
    ),
    Scenario(
        "delay",
        _flow("pause", {"pause": {"type": "delay", "seconds": 600, "next": "done"}, "done": END}),
        Result(
            status="SUCCEEDED",
            outcome="ok",
            steps=("pause", "done"),
            spans=("pause#1 SUCCEEDED", "done#1 SUCCEEDED", "run SUCCEEDED"),
        ),
        then=(StillWaiting(599), Wait(2)),
    ),
    Scenario(
        "for_each",
        _flow(
            "each",
            {
                "each": {
                    "type": "for_each",
                    "items": "$.input.ids",
                    "item_var": "item",
                    "max_items": 5,
                    "concurrency": 1,
                    "body": {"start": "leave"},
                    "next": "done",
                },
                "leave": LEAVE,
                "done": END,
            },
            input={"fields": [{"name": "ids", "type": "list", "required": True}]},
            output={"each": "$.vars.each"},
        ),
        Result(
            status="SUCCEEDED",
            outcome="ok",
            output={
                "each": [
                    {"index": 0, "status": "succeeded", "error_code": "", "vars": {"item": "x"}},
                    {"index": 1, "status": "succeeded", "error_code": "", "vars": {"item": "y"}},
                ]
            },
            steps=("each", "each:0/leave", "each:1/leave", "each", "done"),
            spans=(
                "each#0 FORKED",
                "each:0/leave#1 SUCCEEDED",
                "each:1/leave#1 SUCCEEDED",
                "each#1 SUCCEEDED",
                "done#1 SUCCEEDED",
                "run SUCCEEDED",
            ),
        ),
        input={"ids": ["x", "y"]},
    ),
    Scenario(
        "for_each_starts_no_more_items_than_allowed",
        _flow(
            "each",
            {
                "each": {
                    "type": "for_each",
                    "items": "$.input.ids",
                    "item_var": "item",
                    "max_items": 5,
                    "concurrency": 1,
                    "body": {"start": "nap"},
                    "next": "done",
                },
                "nap": {"type": "delay", "seconds": 10, "next": "leave"},
                "leave": LEAVE,
                "done": END,
            },
            input={"fields": [{"name": "ids", "type": "list", "required": True}]},
        ),
        Result(
            status="SUCCEEDED",
            outcome="ok",
            steps=("each", "each:0/nap", "each:0/leave", "each:1/nap", "each:1/leave")
            + ("each", "done"),
            spans=(
                "each#0 FORKED",
                "each:0/nap#1 SUCCEEDED",
                "each:0/leave#1 SUCCEEDED",
                "each:1/nap#1 SUCCEEDED",
                "each:1/leave#1 SUCCEEDED",
                "each#1 SUCCEEDED",
                "done#1 SUCCEEDED",
                "run SUCCEEDED",
            ),
        ),
        input={"ids": ["x", "y"]},
        then=(Wait(11), StillWaiting(8), Wait(3)),
    ),
    Scenario(
        "end_with_an_error_code",
        _flow("stop", {"stop": {"type": "end", "outcome": "refused", "error_code": "REFUSED"}}),
        Result(
            status="FAILED",
            error_code="REFUSED",
            steps=("stop",),
            spans=("stop#1 SUCCEEDED", "run FAILED REFUSED"),
        ),
    ),
]

QUORUM = {"policy": "quorum", "min_success": 2}
FAILED_BRANCH = _branch("failed", "HTTP_404")
CANCELLED_BRANCH = _branch("cancelled")

JOINS = [
    Scenario(
        "join_all_passes",
        _fork("ab", {"policy": "all"}),
        _join_result(
            a="answered",
            b="answered",
            output={"a": _branch("succeeded", got=1), "b": _branch("succeeded", got=2)},
        ),
        responses={"a": (OK,), "b": (OK_2,)},
        then=(Wait(11), Wait(10)),
    ),
    Scenario(
        "join_all_fails",
        _fork("ab", {"policy": "all"}),
        _join_result("HTTP_404", a="answered", b="failed"),
        responses={"a": (OK,), "b": (MISSING,)},
        then=(Wait(11), Wait(10)),
    ),
    Scenario(
        "join_all_fails_without_waiting_for_the_rest",
        _fork("ab", {"policy": "all"}, a=600),
        _join_result("HTTP_404", a="slept", b="failed"),
        responses={"b": (MISSING,)},
        then=(Wait(21), Wait(600)),
    ),
    Scenario(
        "join_any_passes",
        _fork("ab", {"policy": "any"}),
        _join_result(
            a="failed",
            b="answered",
            output={"a": FAILED_BRANCH, "b": _branch("succeeded", got=2)},
        ),
        responses={"a": (MISSING,), "b": (OK_2,)},
        then=(Wait(11), Wait(10)),
    ),
    Scenario(
        "join_any_fails",
        _fork("ab", {"policy": "any"}),
        _join_result("HTTP_404", a="failed", b="failed"),
        responses={"a": (MISSING,), "b": (MISSING,)},
        then=(Wait(11), Wait(10)),
    ),
    Scenario(
        "join_any_does_not_wait_for_the_rest",
        _fork("ab", {"policy": "any"}, a=600),
        _join_result(
            a="slept",
            b="answered",
            output={"a": CANCELLED_BRANCH, "b": _branch("succeeded", got=2)},
        ),
        responses={"b": (OK_2,)},
        then=(Wait(21), Wait(600)),
    ),
    Scenario(
        "join_quorum_passes",
        _fork("abc", QUORUM),
        _join_result(
            a="failed",
            b="answered",
            c="answered",
            output={
                "a": FAILED_BRANCH,
                "b": _branch("succeeded", got=2),
                "c": _branch("succeeded", got=1),
            },
        ),
        responses={"a": (MISSING,), "b": (OK_2,), "c": (OK,)},
        then=(Wait(11), Wait(10), Wait(10)),
    ),
    Scenario(
        "join_quorum_fails",
        _fork("abc", QUORUM),
        _join_result("HTTP_404", a="answered", b="failed", c="failed"),
        responses={"a": (OK,), "b": (MISSING,), "c": (MISSING,)},
        then=(Wait(11), Wait(10), Wait(10)),
    ),
    Scenario(
        "join_quorum_does_not_wait_for_the_rest",
        _fork("abc", QUORUM, a=600),
        _join_result(
            a="slept",
            b="answered",
            c="answered",
            output={
                "a": CANCELLED_BRANCH,
                "b": _branch("succeeded", got=2),
                "c": _branch("succeeded", got=1),
            },
        ),
        responses={"b": (OK_2,), "c": (OK,)},
        then=(Wait(21), Wait(10), Wait(600)),
    ),
    Scenario(
        "join_all_settled_passes_with_a_failed_branch",
        _fork("ab", {"policy": "all_settled"}),
        _join_result(
            a="failed",
            b="answered",
            output={"a": FAILED_BRANCH, "b": _branch("succeeded", got=2)},
        ),
        responses={"a": (MISSING,), "b": (OK_2,)},
        then=(Wait(11), Wait(10)),
    ),
    Scenario(
        # A failed branch cannot fail this policy, so only the time limit can.
        "join_all_settled_fails_when_time_is_up",
        _fork("ab", {"policy": "all_settled", "timeout_seconds": 60}, b=600),
        _join_result("JOIN_TIMEOUT", a="answered", b="slept"),
        responses={"a": (OK,)},
        then=(Wait(11), StillWaiting(48), Wait(2)),
    ),
]


def _routed(name: str, on_error: Any) -> Scenario:
    """The request answers 404, which must lead to ``right``."""
    ends = {key: {"type": "end", "outcome": key} for key in ("right", "wrong")}
    return Scenario(
        name,
        _flow(
            "call",
            {
                "call": _call("call", "done", on_error=on_error),
                "done": END,
                "right": ends["right"],
                **({"wrong": ends["wrong"]} if "wrong" in str(on_error) else {}),
            },
        ),
        Result(
            status="SUCCEEDED",
            outcome="right",
            steps=("call", "right"),
            spans=("call#1 FAILED HTTP_404", "right#1 SUCCEEDED", "run SUCCEEDED"),
            effects=("GET /api/call",),
        ),
        responses={"call": (MISSING,)},
    )


ERROR_ROUTES = [
    _routed("error_route_for_everything", "right"),
    _routed("error_route_by_code", {"*": "wrong", "NOT_FOUND": "wrong", "HTTP_404": "right"}),
    _routed("error_route_by_category", {"*": "wrong", "NOT_FOUND": "right", "HTTP_500": "wrong"}),
    _routed("error_route_for_the_rest", {"UNAVAILABLE": "wrong", "*": "right"}),
    Scenario(
        "error_without_a_matching_route",
        _flow(
            "call",
            {
                "call": _call("call", "done", on_error={"UNAVAILABLE": "other"}),
                "done": END,
                "other": {"type": "end", "outcome": "other"},
            },
        ),
        Result(
            status="FAILED",
            error_code="HTTP_404",
            steps=("call",),
            spans=("call#1 FAILED HTTP_404", "run FAILED HTTP_404"),
            effects=("GET /api/call",),
        ),
        responses={"call": (MISSING,)},
    ),
]

RETRY = {"max_attempts": 2, "initial_delay_seconds": 10, "jitter": 0}

INTERRUPTIONS = [
    Scenario(
        "retry_then_success",
        _flow("call", {"call": _call("call", "done", retry=RETRY), "done": END}),
        Result(
            status="SUCCEEDED",
            outcome="ok",
            steps=("call", "call", "done"),
            spans=(
                "call#1 RETRYING HTTP_503",
                "call#2 SUCCEEDED",
                "done#1 SUCCEEDED",
                "run SUCCEEDED",
            ),
            effects=("GET /api/call", "GET /api/call"),
        ),
        responses={"call": (DOWN, OK)},
        then=(StillWaiting(9), Wait(2)),
    ),
    Scenario(
        "retries_used_up",
        _flow("call", {"call": _call("call", "done", retry=RETRY), "done": END}),
        Result(
            status="FAILED",
            error_code="HTTP_503",
            steps=("call", "call"),
            spans=(
                "call#1 RETRYING HTTP_503",
                "call#2 FAILED HTTP_503",
                "run FAILED HTTP_503",
            ),
            effects=("GET /api/call", "GET /api/call"),
        ),
        responses={"call": (DOWN, DOWN)},
        then=(StillWaiting(9), Wait(2)),
    ),
    Scenario(
        "cancel_while_waiting",
        _wait_for_approval(),
        Result(
            status="FAILED",
            error_code="RUN_CANCELLED",
            spans=("run FAILED RUN_CANCELLED",),
        ),
        then=(Cancel(),),
    ),
    Scenario(
        "deadline_passed",
        {**_wait_for_approval(), "limits": {"deadline_seconds": 120}},
        Result(
            status="FAILED",
            error_code="RUN_DEADLINE_EXCEEDED",
            spans=("run FAILED RUN_DEADLINE_EXCEEDED",),
        ),
        then=(StillWaiting(119), Wait(2)),
    ),
    Scenario(
        "signal_before_the_wait",
        _wait_for_approval(),
        Result(
            status="SUCCEEDED",
            outcome="ok",
            output={"by": "Ann"},
            steps=("wait", "done"),
            spans=("wait#1 SUCCEEDED", "done#1 SUCCEEDED", "run SUCCEEDED"),
        ),
        before=(Signal("approval", {"by": "Ann"}),),
    ),
    Scenario(
        "signal_during_the_wait",
        _wait_for_approval(),
        Result(
            status="SUCCEEDED",
            outcome="ok",
            output={"by": "Ann"},
            steps=("wait", "done"),
            spans=("wait#1 SUCCEEDED", "done#1 SUCCEEDED", "run SUCCEEDED"),
        ),
        then=(Signal("approval", {"by": "Ann"}),),
    ),
    Scenario(
        "signal_timeout_with_a_route",
        _wait_for_approval(timeout_seconds=60, on_timeout="late"),
        Result(
            status="SUCCEEDED",
            outcome="late",
            output={"by": None},
            steps=("wait", "late"),
            spans=("wait#1 TIMED_OUT", "late#1 SUCCEEDED", "run SUCCEEDED"),
        ),
        then=(StillWaiting(59), Wait(2)),
    ),
    Scenario(
        "signal_timeout_without_a_route",
        _wait_for_approval(timeout_seconds=60),
        Result(
            status="FAILED",
            error_code="SIGNAL_TIMEOUT",
            steps=("wait",),
            spans=("wait#1 FAILED SIGNAL_TIMEOUT", "run FAILED SIGNAL_TIMEOUT"),
        ),
        then=(StillWaiting(59), Wait(2)),
    ),
]

HOLD_THEN_WAIT = {
    **_wait_for_approval(),
    "start": "hold",
    "steps": {"hold": _reserve("a", "wait"), **_wait_for_approval()["steps"]},
    "limits": {"deadline_seconds": 120},
}


def _undone_while_waiting(name: str, error_code: str, *then: Any) -> Scenario:
    return Scenario(
        name,
        HOLD_THEN_WAIT,
        Result(
            status="COMPENSATED",
            error_code=error_code,
            steps=("hold",),
            undone=("hold",),
            spans=(
                "hold#1 SUCCEEDED",
                "undo hold#1 SUCCEEDED",
                f"run COMPENSATED {error_code}",
            ),
            effects=("release res-a", "reserve a"),
        ),
        then=then,
    )


UNDO = [
    _undone_while_waiting("cancel_undoes_what_was_done", "RUN_CANCELLED", Cancel()),
    _undone_while_waiting("deadline_undoes_what_was_done", "RUN_DEADLINE_EXCEEDED", Wait(121)),
    Scenario(
        "failed_request_undoes_the_action_before_it",
        _flow("hold", {"hold": _reserve("a", "call"), "call": _call("call", "done"), "done": END}),
        Result(
            status="COMPENSATED",
            error_code="HTTP_404",
            steps=("hold", "call"),
            undone=("hold",),
            spans=(
                "hold#1 SUCCEEDED",
                "call#1 FAILED HTTP_404",
                "undo hold#1 SUCCEEDED",
                "run COMPENSATED HTTP_404",
            ),
            effects=("GET /api/call", "release res-a", "reserve a"),
        ),
        responses={"call": (MISSING,)},
    ),
    Scenario(
        "three_steps_are_undone_last_first",
        _flow(
            "first",
            {
                "first": _reserve("a", "second"),
                "second": _reserve("b", "third"),
                "third": _reserve("c", "call"),
                "call": _call("call", "done"),
                "done": END,
            },
        ),
        Result(
            status="COMPENSATED",
            error_code="HTTP_404",
            steps=("first", "second", "third", "call"),
            undone=("third", "second", "first"),
            spans=(
                "first#1 SUCCEEDED",
                "second#1 SUCCEEDED",
                "third#1 SUCCEEDED",
                "call#1 FAILED HTTP_404",
                "undo third#1 SUCCEEDED",
                "undo second#1 SUCCEEDED",
                "undo first#1 SUCCEEDED",
                "run COMPENSATED HTTP_404",
            ),
            effects=(
                "GET /api/call",
                "release res-a",
                "release res-b",
                "release res-c",
                "reserve a",
                "reserve b",
                "reserve c",
            ),
        ),
        responses={"call": (MISSING,)},
    ),
    Scenario(
        "undo_that_fails_stops_the_run_for_a_person",
        _flow(
            "charge",
            {
                "charge": _call(
                    "charge",
                    "call",
                    compensate={
                        "type": "request",
                        "connector": "shop",
                        "kind": "rest",
                        "method": "DELETE",
                        "path": "/api/charge",
                    },
                ),
                "call": _call("call", "done"),
                "done": END,
            },
        ),
        Result(
            status="COMPENSATION_FAILED",
            error_code="HTTP_404",
            steps=("charge", "call"),
            events=("run.compensation_failed",),
            spans=(
                "charge#1 SUCCEEDED",
                "call#1 FAILED HTTP_404",
                "undo charge#1 FAILED HTTP_404",
                "run COMPENSATION_FAILED HTTP_404",
            ),
            effects=("DELETE /api/charge", "GET /api/call", "GET /api/charge"),
        ),
        responses={"charge": (OK, MISSING), "call": (MISSING,)},
    ),
]


def _save_that_fails(version: int, rows: int) -> Scenario:
    """The flow goes on after the failure and counts the rows that are there."""
    write = {"type": "action", "action": "test.write", "save": {"x": "$.response.missing"}}
    count = {"type": "action", "action": "test.count", "save": {"rows": "$.response.rows"}}
    return Scenario(
        f"action_whose_save_fails_leaves_{rows}_rows",
        _flow(
            "write",
            {
                "write": {**write, "next": "count", "on_error": "count"},
                "count": {**count, "next": "done"},
                "done": END,
            },
            output={"rows": "$.vars.rows"},
        ),
        Result(
            status="SUCCEEDED",
            outcome="ok",
            output={"rows": rows},
            steps=("write", "count", "done"),
            spans=(
                "write#1 FAILED SAVE_PATH_MISSING",
                "count#1 SUCCEEDED",
                "done#1 SUCCEEDED",
                "run SUCCEEDED",
            ),
            effects=("write write",),
        ),
        semantics_versions=(version,),
    )


def _charge_without_an_answer(name: str, version: int, **differs: Any) -> Scenario:
    refund = {**_call("refund", "", method="POST"), "retry": {"max_attempts": 1}}
    del refund["next"]
    return Scenario(
        name,
        _flow(
            "charge",
            {"charge": _call("charge", "done", method="POST", compensate=refund), "done": END},
        ),
        Result(error_code="HTTP_500", steps=("charge",), **differs),
        responses={"charge": (json_response(500, {}),)},
        semantics_versions=(version,),
    )


CHANGED_IN_VERSION_2 = [
    _save_that_fails(1, rows=1),
    _save_that_fails(2, rows=0),
    _charge_without_an_answer(
        "uncertain_request_is_forgotten",
        1,
        status="FAILED",
        spans=("charge#1 FAILED HTTP_500", "run FAILED HTTP_500"),
        effects=("POST /api/charge",),
    ),
    _charge_without_an_answer(
        "uncertain_request_is_undone",
        2,
        status="COMPENSATED",
        undone=("charge",),
        spans=(
            "charge#1 FAILED HTTP_500",
            "undo charge#1 SUCCEEDED",
            "run COMPENSATED HTTP_500",
        ),
        effects=("POST /api/charge", "POST /api/refund"),
    ),
]


def _charge_with_confirm(name: str, *answers: Any, **differs: Any) -> Scenario:
    """The refund needs the id that the charge saves, and the charge gets no usable answer."""
    refund = {
        **_call("refund", "", method="POST", body={"id": "$.vars.id"}),
        "retry": {"max_attempts": 1},
    }
    del refund["next"]
    charge = _call(
        "charge",
        "done",
        method="POST",
        save={"id": "$.response.body.id"},
        confirm={"path": "/api/charge/last"},
        compensate=refund,
    )
    return Scenario(
        name,
        _flow("charge", {"charge": charge, "done": END}),
        Result(**{"steps": ("charge",), **differs}),
        responses={"charge": (json_response(500, {}),), "charge/last": answers},
        semantics_versions=(2,),
    )


CONFIRM = [
    _charge_with_confirm(
        "confirm_finds_the_result",
        json_response(200, {"id": 81}),
        status="SUCCEEDED",
        outcome="ok",
        steps=("charge", "done"),
        spans=("charge#1 SUCCEEDED", "done#1 SUCCEEDED", "run SUCCEEDED"),
        effects=("GET /api/charge/last", "POST /api/charge"),
    ),
    _charge_with_confirm(
        "confirm_finds_the_result_before_the_undo",
        json_response(503, {}),
        json_response(200, {"id": 81}),
        status="COMPENSATED",
        error_code="HTTP_500",
        undone=("charge",),
        spans=(
            "charge#1 FAILED HTTP_500",
            "confirm charge#1 SUCCEEDED",
            "undo charge#1 SUCCEEDED",
            "run COMPENSATED HTTP_500",
        ),
        effects=(
            "GET /api/charge/last",
            "GET /api/charge/last",
            "POST /api/charge",
            "POST /api/refund",
        ),
    ),
    _charge_with_confirm(
        "confirm_finds_nothing_to_undo",
        json_response(404, {}),
        json_response(404, {}),
        status="COMPENSATED",
        error_code="HTTP_500",
        spans=(
            "charge#1 FAILED HTTP_500",
            "undo charge#1 SKIPPED",
            "run COMPENSATED HTTP_500",
        ),
        effects=("GET /api/charge/last", "GET /api/charge/last", "POST /api/charge"),
    ),
]


def _ship_then_fail(name: str, ship: Any, **differs: Any) -> Scenario:
    """Charge, ship (final), and then a step that is refused."""
    refund = {**_call("refund", "", method="POST"), "retry": {"max_attempts": 1}}
    del refund["next"]
    return Scenario(
        name,
        _flow(
            "charge",
            {
                "charge": _call("charge", "ship", method="POST", compensate=refund),
                "ship": _call(
                    "ship",
                    "receipt",
                    method="POST",
                    confirm={"path": "/api/ship/last"},
                    no_return=True,
                ),
                "receipt": _call("receipt", "done"),
                "done": END,
            },
        ),
        Result(**differs),
        responses={
            "ship": (ship,),
            "ship/last": (json_response(503, {}),),
            "receipt": (json_response(422, {}),),
        },
        semantics_versions=(2,),
    )


NO_RETURN = [
    _ship_then_fail(
        "nothing_is_undone_after_a_final_step",
        json_response(200, {}),
        status="FAILED",
        error_code="HTTP_422",
        steps=("charge", "ship", "receipt"),
        spans=(
            "charge#1 SUCCEEDED",
            "ship#1 SUCCEEDED",
            "receipt#1 FAILED HTTP_422",
            "run FAILED HTTP_422",
        ),
        effects=("GET /api/receipt", "POST /api/charge", "POST /api/ship"),
    ),
    _ship_then_fail(
        "nothing_is_undone_after_an_uncertain_final_step",
        json_response(500, {}),
        status="FAILED",
        error_code="HTTP_500",
        steps=("charge", "ship"),
        spans=("charge#1 SUCCEEDED", "ship#1 FAILED HTTP_500", "run FAILED HTTP_500"),
        effects=("GET /api/ship/last", "POST /api/charge", "POST /api/ship"),
    ),
    _ship_then_fail(
        "refused_final_step_is_followed_by_the_undo",
        json_response(422, {}),
        status="COMPENSATED",
        error_code="HTTP_422",
        steps=("charge", "ship"),
        undone=("charge",),
        spans=(
            "charge#1 SUCCEEDED",
            "ship#1 FAILED HTTP_422",
            "undo charge#1 SUCCEEDED",
            "run COMPENSATED HTTP_422",
        ),
        effects=("POST /api/charge", "POST /api/refund", "POST /api/ship"),
    ),
]

SCENARIOS = [
    *STEP_TYPES,
    *JOINS,
    *ERROR_ROUTES,
    *INTERRUPTIONS,
    *UNDO,
    *CHANGED_IN_VERSION_2,
    *CONFIRM,
    *NO_RETURN,
]
