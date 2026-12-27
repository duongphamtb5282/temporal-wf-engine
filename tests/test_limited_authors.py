"""What a composer may submit (AD-21)."""

import itertools
import json
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from uuid import uuid4

import pytest
from django.db import transaction
from pydantic import TypeAdapter

from flow_common.errors import FlowErrorCode, StepNotAllowed
from flow_common.hashing import canonical_hash
from flow_common.principal import Principal
from flow_core.authoring import lifecycle
from flow_core.authoring.limited_authors import OPEN_STEP_TYPES, check_steps
from flow_core.domain.schema.definition import FlowDefinition, Step
from flow_core.execution import service
from flow_core.models import (
    Flow,
    FlowChangeEvent,
    FlowControlEvent,
    FlowDraftEditor,
    FlowRun,
    FlowVersion,
    VersionStatus,
)

from . import hooks
from .flows import with_declared_undo
from .threads import in_own_connection, wait_until_blocked

SLUG = "order"
SUBMIT = f"/flows/flows/{SLUG}/submit/"
END = {"type": "end", "outcome": "ok"}
BRANCH_END = {"type": "branch_end"}
RESERVE = {"action": "test.reserve", "with": {"sku": "a", "quantity": 1}}
CHARGE = {"connector": "shop", "kind": "rest", "method": "POST", "path": "/api/charge"}
RAW_STEPS = {
    "action": {"type": "action", **RESERVE},
    "request": {"type": "request", **CHARGE},
    "publish": {"type": "publish", "topic": "orders.events"},
    "await_signal": {"type": "await_signal", "signal": "paid"},
}
EVERY_OPEN_TYPE = {
    "input": {"fields": [{"name": "lines", "type": "list", "required": True}]},
    "start": "total",
    "steps": {
        "total": {"type": "compute", "set": {"amount": "1 + 1"}, "next": "check"},
        "check": {
            "type": "decision",
            "cases": [{"when": {"var": "amount", "op": "gt", "value": 1}, "goto": "wait"}],
            "default": "e",
        },
        "wait": {"type": "delay", "seconds": 1, "next": "split"},
        "split": {
            "type": "parallel",
            "branches": {"a": {"start": "a"}, "b": {"start": "b"}},
            "next": "loop",
        },
        "a": {"type": "delay", "seconds": 1, "next": "a_end"},
        "a_end": BRANCH_END,
        "b": {"type": "compute", "set": {"other": "2"}, "next": "b_end"},
        "b_end": BRANCH_END,
        "loop": {
            "type": "for_each",
            "items": "$.input.lines",
            "item_var": "line",
            "max_items": 5,
            "concurrency": 1,
            "body": {"start": "each"},
            "next": "e",
        },
        "each": {"type": "delay", "seconds": 1, "next": "each_end"},
        "each_end": BRANCH_END,
        "e": END,
    },
}


def _on_the_main_path(step):
    return {"start": "raw", "steps": {"raw": {**step, "next": "e"}, "e": END}}


def _with_nested(key, step):
    """The full flow of a composer, with ``step`` instead of the nested step ``key``."""
    steps = EVERY_OPEN_TYPE["steps"]
    holder = {"a": "split", "each": "loop"}[key]
    reference = {
        "a": {"branches": {"a": {"start": "raw"}, "b": {"start": "b"}}},
        "each": {"body": {"start": "raw"}},
    }[key]
    kept = {name: value for name, value in steps.items() if name != key}
    changed = {
        holder: {**steps[holder], **reference},
        "raw": {**step, "next": steps[key]["next"]},
    }
    return {**EVERY_OPEN_TYPE, "steps": {**kept, **changed}}


PLACES = {
    "main_path": _on_the_main_path,
    "parallel_branch": lambda step: _with_nested("a", step),
    "for_each_body": lambda step: _with_nested("each", step),
}


@pytest.fixture
def flow(db, scope, connector):
    return service.create_flow(scope, SLUG)


def _submit(client, token="composer"):
    return client.post(
        SUBMIT, content_type="application/json", headers={"Authorization": f"Bearer {token}"}
    )


def _stored():
    return [
        list(model.objects.order_by("pk").values())
        for model in (Flow, FlowVersion, FlowDraftEditor, FlowChangeEvent, FlowRun)
    ]


def _refusal(*steps):
    return {
        "error": {
            "code": FlowErrorCode.STEP_NOT_ALLOWED,
            "message": f"These steps need the permission rule_engine.author: {', '.join(steps)}.",
        }
    }


def _assert_refused(client, *steps):
    before = _stored()

    response = _submit(client)

    assert (response.status_code, response.json()) == (403, _refusal(*steps))
    assert _stored() == before
    assert FlowVersion.objects.get().status == VersionStatus.DRAFT


# ------------------------------------------------------------------------- open to composers


def test_composer_submits_a_flow_with_every_open_step_type(client, flow):
    service.create_draft(flow, EVERY_OPEN_TYPE, principal=hooks.COMPOSER)
    assert {step["type"] for step in EVERY_OPEN_TYPE["steps"].values()} == OPEN_STEP_TYPES

    response = _submit(client)

    version = FlowVersion.objects.get()
    assert response.status_code == 200
    assert version.status == VersionStatus.SUBMITTED
    assert version.submitted_by_id == hooks.COMPOSER.id
    assert version.definition_hash == canonical_hash(version.definition)


def test_open_step_types_are_those_of_the_plan():
    """``branch_end`` is added, because no branch is valid without it."""
    assert OPEN_STEP_TYPES == {
        "decision",
        "compute",
        "delay",
        "parallel",
        "for_each",
        "branch_end",
        "end",
    }


def test_open_steps_have_no_nested_part_that_calls_something():
    """If this fails, an open step type got a new nested part. ``check_steps`` looks only at the
    type of a step, so it must then also check that part, unless the part can call nothing."""
    models = TypeAdapter(Step).json_schema()["$defs"]
    by_type = {
        model["properties"]["type"]["const"]: model
        for model in models.values()
        if "const" in model.get("properties", {}).get("type", {}) and "Step" in model["title"]
    }

    nested = {
        reference.rpartition("/")[2]
        for name in OPEN_STEP_TYPES
        for reference in _references(by_type[name])
    }

    assert nested == {"Case", "BranchRef", "Join"}
    assert [_references(models[name]) for name in nested] == [[], [], []]


def _references(schema):
    if isinstance(schema, list):
        return [found for item in schema for found in _references(item)]
    if not isinstance(schema, dict):
        return []
    own = [schema["$ref"]] if "$ref" in schema else []
    return own + _references(list(schema.values()))


# ----------------------------------------------------------------------------------- refused


@pytest.mark.parametrize("place", PLACES)
@pytest.mark.parametrize("step_type", RAW_STEPS)
def test_raw_step_is_refused_and_named(client, flow, step_type, place):
    definition = with_declared_undo(PLACES[place](RAW_STEPS[step_type]))
    service.create_draft(flow, definition, principal=hooks.STAFF)

    _assert_refused(client, f"raw ({step_type})")


def test_all_refused_steps_are_named(client, flow):
    steps = {
        "ask": {**RAW_STEPS["action"], "next": "tell"},
        "tell": {**RAW_STEPS["publish"], "next": "e"},
        "e": END,
    }
    service.create_draft(flow, with_declared_undo({"start": "ask", "steps": steps}))

    _assert_refused(client, "ask (action)", "tell (publish)")


@pytest.mark.parametrize(
    ("_case", "extra"),
    [
        ("action_as_undo", {"compensate": {"type": "action", **RESERVE}}),
        ("request_as_undo", {"compensate": {"type": "request", **CHARGE}}),
        ("request_as_confirm", {"confirm": {"path": "/api/charge"}}),
        ("claims_to_be_predefined", {"origin": "notify-customer@3"}),
    ],
)
@pytest.mark.parametrize("step_type", sorted(OPEN_STEP_TYPES))
def test_open_step_cannot_carry_a_raw_part(client, flow, step_type, _case, extra):
    steps = EVERY_OPEN_TYPE["steps"]
    key = next(name for name, step in steps.items() if step["type"] == step_type)
    definition = {**EVERY_OPEN_TYPE, "steps": {**steps, key: {**steps[key], **extra}}}
    service.create_draft(flow, definition, principal=hooks.COMPOSER)
    before = _stored()

    response = _submit(client)

    (field,) = extra
    assert response.status_code == 400
    assert response.json()["error"] == {
        "code": FlowErrorCode.INVALID_DEFINITION,
        "message": "The definition is not valid.",
        "errors": [f"steps.{key}.{step_type}.{field}: Extra inputs are not permitted"],
    }
    assert _stored() == before


def test_step_type_that_is_not_listed_is_refused():
    """As a step type will be that a later release adds."""
    later = FlowDefinition.model_construct(steps={"new": SimpleNamespace(type="later")})

    with pytest.raises(StepNotAllowed) as refused:
        check_steps(later, hooks.COMPOSER)

    assert refused.value.message == _refusal("new (later)")["error"]["message"]


def test_check_covers_what_an_author_wrote_before(client, flow):
    """The composer edits through the service, because ``draft/`` is only for authors."""
    definition = with_declared_undo(PLACES["main_path"](RAW_STEPS["request"]))
    service.create_draft(flow, definition, principal=hooks.STAFF)
    edited = {**definition, "steps": {**definition["steps"], "e": {**END, "outcome": "edited"}}}
    service.save_draft(flow, edited, principal=hooks.COMPOSER)

    _assert_refused(client, "raw (request)")


@pytest.mark.django_db(transaction=True)
def test_raw_step_that_is_saved_while_a_composer_submits_is_refused(scope, connector):
    flow = service.create_flow(scope, SLUG)
    service.create_draft(flow, EVERY_OPEN_TYPE, principal=hooks.COMPOSER)
    raw = with_declared_undo(PLACES["main_path"](RAW_STEPS["request"]))

    with ThreadPoolExecutor(max_workers=1) as pool:
        with transaction.atomic():
            service.save_draft(flow, raw, principal=hooks.STAFF)
            submission = pool.submit(
                in_own_connection, lambda: lifecycle.submit(flow, principal=hooks.COMPOSER)
            )
            wait_until_blocked()
        with pytest.raises(StepNotAllowed) as refused:
            submission.result(timeout=30)

    assert refused.value.message == _refusal("raw (request)")["error"]["message"]
    version = FlowVersion.objects.get()
    assert (version.status, version.definition) == (VersionStatus.DRAFT, raw)


# ----------------------------------------------------------------------------- who is limited


@pytest.mark.parametrize(
    ("step_type", "place"),
    [
        *itertools.product(("action", "request", "publish"), PLACES),
        ("await_signal", "main_path"),  # inside a branch it is not valid for anyone
    ],
)
def test_author_submits_the_same_flows(client, flow, step_type, place):
    definition = with_declared_undo(PLACES[place](RAW_STEPS[step_type]))
    service.create_draft(flow, definition, principal=hooks.STAFF)

    response = _submit(client, "staff")

    assert response.status_code == 200
    assert FlowVersion.objects.get().status == VersionStatus.SUBMITTED


@pytest.mark.parametrize(
    ("_case", "permissions", "status"),
    [
        ("author_who_also_composes", {"rule_engine.author", "rule_engine.compose"}, 200),
        ("own_name_for_the_author", {"site.write"}, 200),
        ("own_name_for_the_composer", {"site.compose"}, 403),
    ],
)
def test_limit_follows_the_permissions(client, flow, settings, _case, permissions, status):
    if any(name.startswith("site.") for name in permissions):
        settings.RULE_ENGINE_AUTHOR_PERMISSION = "site.write"
        settings.RULE_ENGINE_COMPOSE_PERMISSION = "site.compose"
    someone = Principal(kind="user", id="8", permissions=frozenset(permissions))
    settings.RULE_ENGINE_AUTHENTICATOR = lambda request: someone
    service.create_draft(flow, with_declared_undo(PLACES["main_path"](RAW_STEPS["action"])))

    response = _submit(client)

    assert response.status_code == status
    if status == 403:
        assert response.json()["error"] == {
            "code": FlowErrorCode.STEP_NOT_ALLOWED,
            "message": "These steps need the permission site.write: raw (action).",
        }


@pytest.fixture
def someones_run(make_flow, start):
    """A waiting run that the composer did not start."""
    waiting = make_flow(PLACES["main_path"](RAW_STEPS["await_signal"]))
    return start(waiting, principal=hooks.VIEWER)


@pytest.mark.parametrize(
    ("method", "path", "data"),
    [
        ("get", "catalog/", None),
        ("post", "validate/", {"definition": EVERY_OPEN_TYPE}),
        ("get", "flows/", None),
        ("post", "flows/", {"slug": "mine"}),
        ("get", f"flows/{SLUG}/", None),
        ("put", f"flows/{SLUG}/draft/", {"definition": _on_the_main_path({"type": "delay"})}),
        ("post", f"flows/{SLUG}/publish/", {}),
        ("get", "outbox/", None),
        ("post", f"outbox/{uuid4()}/requeue/", {}),
        ("get", "runs/", None),
        ("get", "runs/{run}/", None),
        ("get", "runs/{run}/steps/", None),
        ("get", "runs/{run}/trace/", None),
        ("post", "runs/{run}/cancel/", {}),
        ("post", "runs/{run}/release-key/", {}),
        ("get", "traces/{trace}/", None),
        ("get", "audit/runs/{run}/", None),
        ("get", "audit/changes/", None),
    ],
)
def test_composer_may_do_nothing_else(client, flow, someones_run, method, path, data):
    service.create_draft(flow, EVERY_OPEN_TYPE, principal=hooks.STAFF)
    before = _stored()

    response = getattr(client, method)(
        "/flows/" + path.format(run=someones_run.pk, trace=someones_run.trace_id),
        headers={"Authorization": "Bearer composer"},
        **(
            {"data": json.dumps(data), "content_type": "application/json"}
            if data is not None
            else {}
        ),
    )

    assert response.status_code == 403
    assert response.json() == {
        "error": {"code": FlowErrorCode.FORBIDDEN, "message": "Permission denied."}
    }
    assert _stored() == before
    assert FlowControlEvent.objects.exists() is False
