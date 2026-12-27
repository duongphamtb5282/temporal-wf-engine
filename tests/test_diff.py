"""What an approver is shown of the difference between two definitions (ADR 0045)."""

import copy
from typing import get_args

import pytest

from flow_common.hashing import canonical_hash
from flow_core.authoring.diff import Area, Change, ChangeKind, compare
from flow_core.domain.schema.definition import Step, parse_definition

PERMISSIONS = {"stock.reserve": None, "stock.release": "stock.write", "stock.audit": "stock.read"}
RELEASE = {"type": "action", "action": "stock.release", "with": {"id": "$.vars.id"}}
REFUND = {
    "type": "request",
    "connector": "bank",
    "auth": "refunds",
    "kind": "rest",
    "method": "POST",
    "path": "/refunds",
    "body": {"lines": [{"name": "a", "amount": 1}, {"name": "b", "amount": 2}]},
}
RAW = {
    "input": {
        "fields": [
            {"name": "order_id", "type": "string", "required": True},
            {"name": "size", "type": "enum", "choices": ["s", "m"]},
        ]
    },
    "output": {"total": "$.vars.total"},
    "correlation": "$.input.order_id",
    "start": "reserve",
    "steps": {
        "reserve": {
            "type": "action",
            "action": "stock.reserve",
            "with": {"flag": True, "count": 1, "nothing": None},
            "save": {"id": "$.response.id"},
            "compensate": RELEASE,
            "on_error": {"CONFLICT": "refused", "*": "refused"},
            "next": "charge",
        },
        "charge": {
            "type": "request",
            "connector": "bank",
            "kind": "rest",
            "method": "POST",
            "path": "/charges",
            "retry": {"max_attempts": 3, "retry_when": {"var": "x", "op": "eq", "value": 1}},
            "confirm": {"path": "/charges/{id}", "path_params": {"id": "$.input.order_id"}},
            "compensate": REFUND,
            "next": "approval",
        },
        "approval": {
            "type": "await_signal",
            "signal": "approved",
            "payload": {"fields": [{"name": "note", "type": "string"}]},
            "send_permission": "orders.approve",
            "next": "decide",
        },
        "decide": {
            "type": "decision",
            "cases": [
                {"when": {"all": [{"var": "total", "op": "gt", "value": 10}]}, "goto": "split"},
                {"when": {"var": "total", "op": "eq", "value": 0}, "goto": "refused"},
            ],
            "default": "each",
        },
        "split": {
            "type": "parallel",
            "branches": {"a": {"start": "tell"}, "b": {"start": "pause"}},
            "join": {"policy": "quorum", "min_success": 1},
            "next": "each",
        },
        "tell": {
            "type": "publish",
            "topic": "orders",
            "payload": {"id": "$.input.order_id"},
            "undo": "none",
            "undo_reason": "a message cannot be taken back",
            "next": "branch_done",
        },
        "pause": {"type": "delay", "seconds": 5, "next": "branch_done"},
        "each": {
            "type": "for_each",
            "items": "$.vars.lines",
            "item_var": "line",
            "max_items": 5,
            "concurrency": 2,
            "body": {"start": "price"},
            "next": "done",
        },
        "price": {"type": "compute", "set": {"total": "a * b"}, "next": "branch_done"},
        "branch_done": {"type": "branch_end"},
        "refused": {"type": "end", "outcome": "refused", "error_code": "REFUSED"},
        "done": {"type": "end", "outcome": "ok"},
    },
}


@pytest.fixture
def definition():
    """Every step type and every nested part, with the defaults written out as they are stored."""
    return parse_definition(copy.deepcopy(RAW)).model_dump(mode="json", by_alias=True)


def _at(value, path):
    for key in path:
        value = value[key]
    return value


def _changed(definition, path, value):
    result = copy.deepcopy(definition)
    _at(result, path[:-1])[path[-1]] = value
    return result


# ------------------------------------------------------------------- nothing is left out


def _nodes(value, path=()):
    """The path of everything inside ``value``."""
    items = value.items() if isinstance(value, dict) else enumerate(value)
    for key, inner in items:
        yield (*path, key)
        if isinstance(inner, (dict, list)):
            yield from _nodes(inner, (*path, key))


def _every_edit(definition):
    """One draft for each thing that can be replaced, removed or added, at every depth."""
    for path in list(_nodes(definition)):
        yield path, _changed(definition, path, "something else")
        yield path, _changed(definition, path, None)
        removed = copy.deepcopy(definition)
        del _at(removed, path[:-1])[path[-1]]
        yield path, removed
        value = _at(definition, path)
        if isinstance(value, dict):
            yield path, _changed(definition, (*path, "new"), None)
        if isinstance(value, list):
            yield path, _changed(definition, path, [*value, "new"])
            yield path, _changed(definition, path, value[::-1])


def _names(items):
    return [item["name"] for item in items]


def _index(container, key):
    """Where a path leads to in a list whose items are found by their name."""
    if isinstance(container, list) and isinstance(key, str):
        return _names(container).index(key)
    return key


def _apply(definition, changes):
    """Make the changes that an approver is shown to a copy of ``definition``. What is shown once
    more by itself, from inside a part that was shown whole, is not needed for that."""
    result = {"root": copy.deepcopy(definition)}
    whole = set()
    for change in changes:
        if any(change.path[:size] in whole for size in range(len(change.path))):
            continue
        *parents, last = ("root", *change.path)
        container = result
        for key in parents:
            container = container[_index(container, key)]
        if change.kind == ChangeKind.REORDERED:
            container[last].sort(key=lambda item, order=change.after: order.index(item["name"]))
            continue
        whole.add(change.path)
        if change.kind == ChangeKind.REMOVED:
            del container[_index(container, last)]
        elif change.kind == ChangeKind.ADDED and isinstance(container, list):
            container.append(copy.deepcopy(change.after))
        else:
            container[_index(container, last)] = copy.deepcopy(change.after)
    return result["root"]


def _is_same(one, other):
    return canonical_hash(one) == canonical_hash(other)


def test_every_possible_edit_is_shown_completely(definition):
    """Whoever makes the shown changes to the live version gets exactly the draft."""
    for path, draft in _every_edit(definition):
        changes = compare(definition, draft, PERMISSIONS)
        assert bool(changes) is not _is_same(definition, draft), path
        assert _is_same(_apply(definition, changes), draft), path


def test_definition_here_has_every_type_of_step(definition):
    """Otherwise the test above would not look at the parts of a new one."""
    union, _ = get_args(Step)
    known = {get_args(step.model_fields["type"].annotation)[0] for step in get_args(union)}

    assert {step["type"] for step in definition["steps"].values()} == known


def test_first_version_is_shown_completely(definition):
    empty = {"input": {"fields": []}, "output": {}, "steps": {}}

    changes = compare(None, definition, PERMISSIONS)

    assert {change.kind for change in changes} == {ChangeKind.ADDED}
    assert _is_same(_apply(empty, changes), definition)
    added_steps = {change.path[1] for change in changes if len(change.path) == 2}
    assert added_steps >= set(definition["steps"])


def test_equal_definitions_have_no_changes(definition):
    assert compare(definition, copy.deepcopy(definition), PERMISSIONS) == []


@pytest.mark.parametrize(
    ("_case", "before", "after"),
    [("one_and_true", 1, True), ("zero_and_false", 0, False), ("null_and_absent", None, ...)],
)
def test_values_that_python_calls_equal_are_still_told_apart(definition, _case, before, after):
    path = ("steps", "reserve", "with", "x")
    live = _changed(definition, path, before)
    draft = definition if after is ... else _changed(definition, path, after)

    kind = ChangeKind.REMOVED if after is ... else ChangeKind.CHANGED
    shown = None if after is ... else after
    (change,) = compare(live, draft, PERMISSIONS)
    assert (change.kind, change.path) == (kind, path)
    assert (change.before, change.after) == (before, shown)
    assert type(change.after) is type(shown)


# ------------------------------------------------------------------ where a change is shown


@pytest.mark.parametrize(
    ("area", "path"),
    [
        (Area.STEP, ("steps", "decide", "cases", 0, "when", "all", 0, "value")),
        (Area.STEP, ("steps", "decide", "cases", 1, "goto")),
        (Area.STEP, ("steps", "split", "branches", "b", "start")),
        (Area.STEP, ("steps", "split", "join", "min_success")),
        (Area.STEP, ("steps", "each", "body", "start")),
        (Area.STEP, ("steps", "price", "set", "total")),
        (Area.STEP, ("steps", "charge", "confirm", "path")),
        (Area.STEP, ("steps", "charge", "retry", "retry_when", "value")),
        (Area.STEP, ("steps", "charge", "compensate", "path")),
        (Area.STEP, ("steps", "charge", "compensate", "retry", "max_attempts")),
        (Area.STEP, ("steps", "reserve", "compensate", "with", "id")),
        (Area.STEP, ("steps", "reserve", "no_return")),
        (Area.STEP, ("steps", "tell", "payload", "id")),
        (Area.CONTRACT, ("output", "total")),
        (Area.CONTRACT, ("steps", "done", "outcome")),
        (Area.CONTRACT, ("steps", "approval", "signal")),
        (Area.CONNECTOR, ("steps", "charge", "connector")),
        (Area.CONNECTOR, ("steps", "charge", "auth")),
        (Area.CONNECTOR, ("steps", "charge", "compensate", "connector")),
        (Area.CONNECTOR, ("steps", "charge", "compensate", "auth")),
        (Area.PERMISSION, ("steps", "approval", "send_permission")),
        (Area.UNDO, ("steps", "tell", "undo_reason")),
        (Area.FLOW, ("start",)),
        (Area.FLOW, ("correlation",)),
        (Area.FLOW, ("concurrency",)),
        (Area.FLOW, ("limits", "deadline_seconds")),
    ],
)
def test_one_edit_is_one_change_in_its_area(definition, area, path):
    after = "something else"

    changes = compare(definition, _changed(definition, path, after), PERMISSIONS)

    assert changes == [Change(area, ChangeKind.CHANGED, path, _at(definition, path), after)]


@pytest.mark.parametrize(
    ("_case", "stored", "shown"),
    [
        ("input", ("input", "fields"), ("input", "fields")),
        (
            "signal",
            ("steps", "approval", "payload", "fields"),
            ("steps", "approval", "payload", "fields"),
        ),
    ],
)
def test_field_is_named_and_does_not_move_the_others(definition, _case, stored, shown):
    fields = _at(definition, stored)
    first = {**fields[0], "name": "first"}
    draft = _changed(definition, stored, [first, {**fields[0], "sensitive": True}, *fields[1:]])

    changes = compare(definition, draft, PERMISSIONS)

    name = fields[0]["name"]
    assert changes == [
        Change(Area.CONTRACT, ChangeKind.CHANGED, (*shown, name, "sensitive"), False, True),
        Change(Area.CONTRACT, ChangeKind.ADDED, (*shown, "first"), None, first),
        Change(
            Area.CONTRACT,
            ChangeKind.REORDERED,
            shown,
            _names(fields),
            ["first", *_names(fields)],
        ),
    ]


@pytest.mark.parametrize(
    ("_case", "path", "action", "before", "after"),
    [
        ("gained", ("steps", "reserve", "action"), "stock.audit", None, "stock.read"),
        (
            "of_an_undo",
            ("steps", "reserve", "compensate", "action"),
            "stock.audit",
            "stock.write",
            "stock.read",
        ),
        (
            "lost",
            ("steps", "reserve", "compensate", "action"),
            "stock.reserve",
            "stock.write",
            None,
        ),
    ],
)
def test_another_action_also_shows_the_permission_it_needs(
    definition, _case, path, action, before, after
):
    changes = compare(definition, _changed(definition, path, action), PERMISSIONS)

    kinds = {(True, False): ChangeKind.ADDED, (False, True): ChangeKind.REMOVED}
    kind = kinds.get((before is None, after is None), ChangeKind.CHANGED)
    assert changes == [
        Change(Area.STEP, ChangeKind.CHANGED, path, _at(definition, path), action),
        Change(Area.PERMISSION, kind, (*path, "permission"), before, after),
    ]


def test_step_that_is_new_shows_what_is_special_about_it_again(definition):
    step = {
        **definition["steps"]["charge"],
        "compensate": None,
        "undo": "none",
        "undo_reason": "nobody pays back",
    }
    path = ("steps", "extra")

    changes = compare(definition, _changed(definition, path, step), PERMISSIONS)

    assert changes == [
        Change(Area.STEP, ChangeKind.ADDED, path, None, step),
        Change(Area.CONNECTOR, ChangeKind.ADDED, (*path, "connector"), None, "bank"),
        Change(Area.UNDO, ChangeKind.ADDED, (*path, "undo"), None, "none"),
        Change(Area.UNDO, ChangeKind.ADDED, (*path, "undo_reason"), None, "nobody pays back"),
    ]


def test_undo_that_is_removed_shows_the_connector_and_permission_it_used(definition):
    draft = _changed(definition, ("steps", "charge", "compensate"), None)
    draft = _changed(draft, ("steps", "reserve", "compensate"), None)

    changes = compare(definition, draft, PERMISSIONS)

    charge = ("steps", "charge", "compensate")
    reserve = ("steps", "reserve", "compensate")
    assert {(change.area, change.kind, change.path) for change in changes} == {
        (Area.STEP, ChangeKind.CHANGED, charge),
        (Area.CONNECTOR, ChangeKind.REMOVED, (*charge, "connector")),
        (Area.CONNECTOR, ChangeKind.REMOVED, (*charge, "auth")),
        (Area.STEP, ChangeKind.CHANGED, reserve),
        (Area.PERMISSION, ChangeKind.REMOVED, (*reserve, "action", "permission")),
    }
    assert len(changes) == 5


def test_name_of_an_argument_is_not_taken_for_a_setting_of_the_step(definition):
    path = ("steps", "reserve", "with", "connector")

    (change,) = compare(definition, _changed(definition, path, "bank"), PERMISSIONS)

    assert (change.area, change.path) == (Area.STEP, path)


@pytest.mark.parametrize("steps", [None, [], "x", {"a": None}, {"a": {"action": ["x"]}}])
def test_live_version_that_cannot_be_read_is_still_compared(definition, steps):
    live = {**definition, "steps": steps}

    changes = compare(live, definition, PERMISSIONS)

    assert _is_same(_apply(live, changes), definition)
