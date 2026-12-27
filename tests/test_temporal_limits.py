"""What the Temporal runtime refuses (AD-8, AD-31)."""

import pytest

from flow_core.domain.schema.definition import parse_definition
from flow_integrations.registry import _REGISTRY, action
from flow_temporal.limits import unsupported

LONGER = "Let another system do longer work and answer with a signal."
END = {"type": "end", "outcome": "ok"}
BRANCH_END = {"type": "branch_end"}


@pytest.fixture
def slow_action():
    def register(seconds):
        name = f"temporal_limits.{seconds}"
        action(name, timeout_seconds=seconds)(lambda ctx, data: None)
        names.append(name)
        return name

    names = []
    yield register
    for name in names:
        del _REGISTRY[name]


def request(next_step, *, attempts=1, **extra):
    call = {"connector": "shop", "kind": "rest", "method": "POST", "path": "/api/x"}
    return {
        "type": "request",
        **call,
        "retry": {"max_attempts": attempts},
        "next": next_step,
        **extra,
    }


def reasons(start, **steps):
    return unsupported(parse_definition({"start": start, "steps": {**steps, "done": END}}))


def for_each(items, body):
    return {
        "type": "for_each",
        "items": "$.input.lines",
        "item_var": "line",
        "max_items": items,
        "concurrency": 5,
        "body": {"start": body},
        "next": "done",
    }


def too_many(key, count):
    return [
        f"steps.{key}: up to {count} activities can run in this fork, counting retries."
        " At most 1000 are allowed."
    ]


@pytest.mark.parametrize(
    ("items", "attempts", "refused"), [(100, 10, None), (91, 11, 1001), (1000, 1, None)]
)
def test_retries_count_in_a_loop(items, attempts, refused):
    found = reasons(
        "each",
        each=for_each(items, "send"),
        send=request("stop", attempts=attempts),
        stop=BRANCH_END,
    )

    assert found == (too_many("each", refused) if refused else [])


def test_the_longest_way_through_a_branch_counts():
    found = reasons(
        "each",
        each=for_each(100, "choose"),
        choose={
            "type": "decision",
            "cases": [{"when": {"var": "$.input.a", "op": "eq", "value": 1}, "goto": "short"}],
            "default": "long",
        },
        short=request("stop", attempts=2),
        long=request("last", attempts=5, on_error="rescue"),
        rescue=request("last", attempts=3),
        last=request("stop", attempts=3),
        stop=BRANCH_END,
    )

    assert found == too_many("each", 1100)


def test_a_very_long_branch_is_still_counted():
    """``RULE_ENGINE_MAX_STEPS`` can be raised far above what Python can recurse."""
    long = {f"s{n}": request(f"s{n + 1}") for n in range(3000)}

    found = reasons("each", each=for_each(1, "s0"), **long, s3000=BRANCH_END)

    assert found == too_many("each", 3000)


def test_the_branches_of_a_fork_are_added_up():
    found = reasons(
        "fork",
        fork={
            "type": "parallel",
            "branches": {"a": {"start": "one"}, "b": {"start": "two"}},
            "next": "done",
        },
        one=request("stop", attempts=600),
        two=request("stop", attempts=401),
        stop=BRANCH_END,
    )

    assert found == too_many("fork", 1001)


def test_each_step_with_an_effect_counts_once():
    found = reasons(
        "each",
        each=for_each(334, "act"),
        act={"type": "action", "action": "x", "next": "tell"},
        tell={"type": "publish", "topic": "t", "next": "leave"},
        leave=request("sum", attempts=10, detach=True),
        sum={"type": "compute", "set": {"a": "1"}, "next": "pause"},
        pause={"type": "delay", "seconds": 1, "next": "stop"},
        stop=BRANCH_END,
    )

    assert found == too_many("each", 1002)


def test_the_main_path_has_no_such_limit():
    assert reasons("send", send=request("done", attempts=2000)) == []


@pytest.mark.parametrize(("seconds", "refused"), [(50, False), (50.5, True)])
def test_limit_of_a_request(seconds, refused):
    found = reasons("send", send=request("done", timeout_seconds=seconds))

    said = f"steps.send: its limit of 50.5 seconds is above 50 seconds. {LONGER}"
    assert found == ([said] if refused else [])


def test_limit_of_an_action(slow_action):
    found = reasons(
        "a",
        a={"type": "action", "action": slow_action(50), "next": "b"},
        b={"type": "action", "action": slow_action(51), "next": "done"},
    )

    assert found == [f"steps.b: its limit of 51 seconds is above 50 seconds. {LONGER}"]


def test_limits_of_undo_and_confirm(slow_action):
    undo = {
        "type": "request",
        "connector": "shop",
        "kind": "rest",
        "method": "POST",
        "path": "/api/undo",
        "timeout_seconds": 60,
    }
    found = reasons(
        "a",
        a=request("b", compensate=undo, confirm={"path": "/api/x", "timeout_seconds": 70}),
        b=request("done", compensate={"type": "action", "action": slow_action(80)}),
    )

    assert found == [
        f"steps.a: compensate: its limit of 60 seconds is above 50 seconds. {LONGER}",
        f"steps.a: confirm: its limit of 70 seconds is above 50 seconds. {LONGER}",
        f"steps.b: compensate: its limit of 80 seconds is above 50 seconds. {LONGER}",
    ]


def test_every_reason_is_given():
    found = reasons(
        "each",
        each=for_each(1000, "send"),
        send=request("stop", attempts=2, timeout_seconds=60),
        stop=BRANCH_END,
    )

    assert found == [
        *too_many("each", 2000),
        f"steps.send: its limit of 60 seconds is above 50 seconds. {LONGER}",
    ]


def test_an_action_that_is_not_registered_is_left_to_validation():
    assert reasons("a", a={"type": "action", "action": "nobody.knows", "next": "done"}) == []
