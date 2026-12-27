import json
import re
from pathlib import Path

import pytest

from flow_common.errors import BreakingChangeError, PublishError
from flow_core.domain.semantics import versions
from flow_core.execution import service
from flow_core.models import FlowVersion, RunStatus, VersionStatus

from .flows import NOT_UNDONE

pytestmark = pytest.mark.usefixtures("approval_off")


def _publish(definition, scope="acme"):
    flow = service.create_flow(scope, "f")
    return service.publish_version(service.create_draft(flow, definition))


def _end():
    return {"type": "end", "outcome": "done"}


def test_valid_definition_publishes(db):
    version = _publish({"start": "finish", "steps": {"finish": _end()}})

    assert version.status == "PUBLISHED"
    assert version.requires_async is False
    assert version.contract_major == 1


@pytest.mark.parametrize(
    ("_case", "definition", "message"),
    [
        (
            "unknown_target",
            {"start": "a", "steps": {"a": {"type": "delay", "seconds": 1, "next": "zzz"}}},
            "steps.a: unknown step: zzz",
        ),
        (
            "unknown_action",
            {
                "start": "a",
                "steps": {
                    "a": {"type": "action", "action": "nope", "next": "e", **NOT_UNDONE},
                    "e": _end(),
                },
            },
            "steps.a: action not registered: nope",
        ),
        (
            "cycle",
            {
                "start": "a",
                "steps": {
                    "a": {"type": "delay", "seconds": 1, "next": "b"},
                    "b": {"type": "delay", "seconds": 1, "next": "a"},
                },
            },
            "steps: the graph has a cycle",
        ),
        (
            "unreachable",
            {"start": "e", "steps": {"e": _end(), "x": _end()}},
            "steps.x: is unreachable",
        ),
        (
            "unknown_input_ref",
            {
                "start": "c",
                "steps": {
                    "c": {"type": "compute", "set": {"v": "1"}, "next": "e"},
                    "e": _end(),
                },
                "output": {"x": "$.input.missing"},
            },
            "output: unknown input field in $.input.missing",
        ),
    ],
)
def test_invalid_definition_is_rejected(db, _case, definition, message):
    with pytest.raises(PublishError) as error:
        _publish(definition)

    assert error.value.errors == [message]


def test_request_must_stay_inside_connector(db, connector):
    definition = {
        "start": "r",
        "steps": {
            "r": {
                "type": "request",
                "connector": "shop",
                "kind": "rest",
                "method": "GET",
                "path": "/admin/secret",
                "next": "e",
            },
            "e": _end(),
        },
    }

    with pytest.raises(PublishError) as error:
        _publish(definition)

    assert error.value.errors == ["steps.r: path is outside the allowed prefixes of shop"]


def test_request_cannot_set_auth_header(db, connector):
    definition = {
        "start": "r",
        "steps": {
            "r": {
                "type": "request",
                "connector": "shop",
                "kind": "rest",
                "method": "GET",
                "path": "/api/x",
                "headers": {"Authorization": "Bearer stolen"},
                "next": "e",
            },
            "e": _end(),
        },
    }

    with pytest.raises(PublishError) as error:
        _publish(definition)

    assert error.value.errors == [
        "steps.r: header Authorization is set by the connector and cannot be used"
    ]


def test_breaking_change_needs_acknowledgement(db):
    flow = service.create_flow("acme", "f")
    first = {
        "input": {"fields": [{"name": "a", "type": "string"}]},
        "start": "e",
        "steps": {"e": _end()},
    }
    second = {"start": "e", "steps": {"e": _end()}}
    service.publish_version(service.create_draft(flow, first))
    draft = service.create_draft(flow, second)

    with pytest.raises(BreakingChangeError) as error:
        service.publish_version(draft)
    published = service.publish_version(draft, acknowledge_breaking=True)

    assert error.value.changes == ["input field removed: a"]
    assert published.contract_major == 2


# ------------------------------------------------------------- how the effect of a step is undone

CHARGE = {
    "type": "request",
    "connector": "shop",
    "kind": "rest",
    "method": "POST",
    "path": "/api/charge",
    "next": "done",
}
WRITE = {"type": "action", "action": "test.write", "next": "done"}
MESSAGE = {"type": "publish", "topic": "orders", "next": "done"}
QUERY = {
    "type": "request",
    "connector": "shop",
    "kind": "graphql",
    "document": "mutation { a }",
    "path": "/api/graphql/",
    "next": "done",
}
UNWRITE = {"type": "action", "action": "test.unwrite"}


def _one(step, **extra):
    return {"start": "only", "steps": {"only": {**step, **extra}, "done": _end()}}


@pytest.fixture
def topics(settings):
    settings.RULE_ENGINE_PUBLISH_TOPICS = ["orders"]


def _not_declared(*choices, step="only"):
    choices = [*choices, '"undo": "none" with an undo_reason']
    return f"steps.{step}: must declare how it is undone: {' or '.join(choices)}"


effects = pytest.mark.parametrize(
    "step",
    [CHARGE, {**CHARGE, "method": "DELETE"}, QUERY, WRITE, MESSAGE],
    ids=["post", "delete", "graphql", "action", "publish"],
)


@effects
def test_step_with_an_undeclared_effect_is_refused(connector, topics, step):
    flow = service.create_flow("acme", "f")
    draft = service.create_draft(flow, _one(step))

    with pytest.raises(PublishError) as error:
        service.publish_version(draft)

    choices = ["no_return"] if step is MESSAGE else ["compensate", "no_return"]
    assert error.value.errors == [_not_declared(*choices)]
    draft.refresh_from_db()
    assert (draft.status, draft.published_at) == (VersionStatus.DRAFT, None)
    flow.refresh_from_db()
    assert flow.active_version is None


@pytest.mark.parametrize("step", [CHARGE, WRITE], ids=["request", "action"])
def test_error_offers_only_what_a_detached_step_can_use(connector, step):
    with pytest.raises(PublishError) as error:
        _publish(_one(step, detach=True))

    assert error.value.errors == [_not_declared()]


@effects
def test_reason_for_no_undo_is_accepted_and_kept(connector, topics, step):
    reason = "the customer keeps the voucher"

    version = _publish(_one(step, undo="none", undo_reason=f" {reason} "))

    assert version.status == VersionStatus.PUBLISHED
    assert version.definition["steps"]["only"]["undo_reason"] == reason


@pytest.mark.parametrize(
    "step",
    [
        {**CHARGE, "compensate": UNWRITE},
        {**WRITE, "compensate": UNWRITE},
        {**CHARGE, "no_return": True, "confirm": {"path": "/api/charge"}},
        {**WRITE, "no_return": True},
        {**MESSAGE, "no_return": True},
    ],
    ids=["post_undo", "action_undo", "post_final", "action_final", "publish_final"],
)
def test_undo_and_no_return_are_declarations(connector, topics, step):
    assert _publish(_one(step)).status == VersionStatus.PUBLISHED


@pytest.mark.parametrize(
    ("_case", "declared", "message"),
    [
        ("missing", {"undo": "none"}, "undo_reason is required"),
        ("null", {"undo": "none", "undo_reason": None}, "undo_reason is required"),
        ("empty", {"undo": "none", "undo_reason": ""}, "at least 1 character"),
        ("spaces", {"undo": "none", "undo_reason": "  \n "}, "at least 1 character"),
        ("alone", {"undo_reason": "why"}, "only valid with undo"),
        ("other_word", {"undo": "later", "undo_reason": "why"}, "Input should be 'none'"),
        (
            "contradiction",
            {"undo": "none", "undo_reason": "why", "compensate": UNWRITE},
            "undo cannot be combined with compensate or no_return",
        ),
        (
            "final",
            {"undo": "none", "undo_reason": "why", "no_return": True},
            "undo cannot be combined with compensate or no_return",
        ),
    ],
)
@pytest.mark.parametrize("step", [CHARGE, WRITE, MESSAGE], ids=["request", "action", "publish"])
def test_incomplete_declaration_is_refused(connector, topics, step, _case, declared, message):
    if step is MESSAGE and "compensate" in declared:
        message = "Extra inputs are not permitted"
    with pytest.raises(PublishError) as error:
        _publish(_one(step, **declared))

    assert len(error.value.errors) == 1
    assert error.value.errors[0].startswith("steps.only.")
    assert message in error.value.errors[0]


def test_steps_without_an_effect_need_no_declaration(connector):
    definition = {
        "input": {"fields": [{"name": "items", "type": "list", "default": [1]}]},
        "start": "look",
        "steps": {
            "look": {**CHARGE, "method": "GET", "next": "choose"},
            "choose": {
                "type": "decision",
                "cases": [{"when": {"ref": "$.input.items", "op": "exists"}, "goto": "add"}],
                "default": "add",
            },
            "add": {"type": "compute", "set": {"x": "1 + 1"}, "next": "pause"},
            "pause": {"type": "delay", "seconds": 1, "next": "ask"},
            "ask": {"type": "await_signal", "signal": "go", "next": "fork"},
            "fork": {
                "type": "parallel",
                "branches": {"a": {"start": "a"}, "b": {"start": "b"}},
                "next": "each",
            },
            "a": {"type": "branch_end"},
            "b": {"type": "branch_end"},
            "each": {
                "type": "for_each",
                "items": "$.input.items",
                "item_var": "item",
                "max_items": 5,
                "concurrency": 1,
                "body": {"start": "c"},
                "next": "done",
            },
            "c": {"type": "branch_end"},
            "done": _end(),
        },
    }

    assert _publish(definition).status == VersionStatus.PUBLISHED


def test_every_undeclared_step_is_named(connector):
    definition = {
        "start": "first",
        "steps": {
            "first": {**WRITE, "next": "each"},
            "each": {
                "type": "for_each",
                "items": "$.input.items",
                "item_var": "item",
                "max_items": 5,
                "concurrency": 1,
                "body": {"start": "inner"},
                "next": "done",
            },
            "inner": {**CHARGE, "next": "end"},
            "end": {"type": "branch_end"},
            "done": _end(),
        },
        "input": {"fields": [{"name": "items", "type": "list", "default": [1]}]},
    }

    with pytest.raises(PublishError) as error:
        _publish(definition)

    # ``no_return`` is refused inside a branch, so it is not offered there.
    assert error.value.errors == [
        _not_declared("compensate", "no_return", step="first"),
        _not_declared("compensate", step="inner"),
    ]


def test_version_published_before_the_rule_is_not_affected(db, principal, settle, monkeypatch):
    definition = _one(WRITE)
    monkeypatch.setattr(versions, "LATEST", 1)
    old = _publish(definition)
    monkeypatch.undo()

    run = service.start_run("acme", "f", {}, principal=principal)
    settle()
    service.publish_version(FlowVersion.objects.get(pk=old.pk))

    run.refresh_from_db()
    assert (run.status, run.version_id) == (RunStatus.SUCCEEDED, old.pk)
    with pytest.raises(PublishError):
        service.publish_version(service.create_draft(old.flow, definition))


def test_example_in_the_readme_can_be_published(connector):
    readme = (Path(__file__).parent.parent / "README.md").read_text()
    (example,) = re.findall(r"```json\n(.*?)```", readme, re.DOTALL)

    assert _publish(json.loads(example)).status == VersionStatus.PUBLISHED
