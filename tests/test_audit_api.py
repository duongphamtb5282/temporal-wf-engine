"""Reading the trail of a run over HTTP: for auditors of its scope, and for nobody else."""

import uuid

import pytest
from django.db import connection
from django.test.utils import CaptureQueriesContext, override_settings

from rule_engine.engine import service
from rule_engine.models import FlowAudit, FlowRun, RunStatus

from . import hooks
from .fakes import FakeSender, json_response

SIMPLE = {"start": "e", "steps": {"e": {"type": "end", "outcome": "ok"}}}
NO_TRAIL = {
    "error": {"code": "NOT_FOUND", "message": "No trail exists yet for a run with this id."}
}
DENIED = {"error": {"code": "FORBIDDEN", "message": "Permission denied."}}
UNAUTHENTICATED = {"error": {"code": "UNAUTHENTICATED", "message": "Unauthenticated."}}


def _get(client, run_id, token="auditor"):
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    return client.get(f"/flows/audit/runs/{run_id}/", headers=headers)


def _step(step, **fields):
    return {
        "step": step,
        "status": "SUCCEEDED",
        "branch": "",
        "kind": "FORWARD",
        "attempt": 1,
        "at_ms": 0,
        "duration_ms": 0,
        "error_category": "",
        "error_code": "",
        "http_status": None,
        "retry_delay_ms": None,
        "next_step": "",
        "case": None,
        "checks": "",
        "build": "",
        **fields,
    }


def _check(value):
    return {"ref": "$.input.n", "op": "eq", "value": value}


def _wait_for(signal, next_step):
    return {"type": "await_signal", "signal": signal, "send_permission": "", "next": next_step}


# Retries once, decides, waits for a signal and then for one that never comes.
FULL = {
    "input": {"fields": [{"name": "n", "type": "integer", "required": True}]},
    "start": "load",
    "steps": {
        "load": {
            "type": "request",
            "connector": "shop",
            "kind": "rest",
            "method": "GET",
            "path": "/api/load",
            "retry": {"max_attempts": 2, "initial_delay_seconds": 10, "jitter": 0},
            "next": "decide",
        },
        "decide": {
            "type": "decision",
            "cases": [
                {"when": {"all": [_check(1), _check(2)]}, "goto": "done"},
                {"when": {"not": _check(3)}, "goto": "wait"},
            ],
            "default": "done",
        },
        "wait": _wait_for("go", "again"),
        "again": _wait_for("more", "done"),
        "done": {"type": "end", "outcome": "ok"},
    },
}


def test_shows_the_whole_trail(client, connector, make_flow, start, settle, all_clocks):
    FakeSender.queue.extend([json_response(503, {}), json_response(200, {})])
    flow = make_flow(FULL)
    run = start(flow, {"n": 1}, principal=hooks.VIEWER)
    settle()
    all_clocks(10)
    settle()
    all_clocks(5)
    service.send_signal(run.scope, run.pk, "go", {}, principal=hooks.VIEWER)
    settle()
    all_clocks(5)
    reason = "customer withdrew"
    service.cancel_run(run.scope, run.pk, principal=hooks.OPERATOR, reason=reason)
    settle()

    response = _get(client, run.pk)

    assert response.status_code == 200
    body = response.json()
    # Durations come from the real clock.
    for step in body["trail"]["steps"]:
        assert step["duration_ms"] >= 0
        step["duration_ms"] = 0
    run.refresh_from_db()
    version = flow.active_version
    assert body == {
        "trail": {
            "run_id": str(run.pk),
            "flow": flow.slug,
            "status": RunStatus.FAILED,
            "outcome": "",
            "error_code": "RUN_CANCELLED",
            "failed_step": "again",
            "needs_attention": False,
            "started_at": run.created_at.isoformat(),
            "finished_at": run.finished_at.isoformat(),
            "trace_id": run.trace_id,
            "started_by": {
                "trigger": "API",
                "kind": hooks.VIEWER.kind,
                "id": hooks.VIEWER.id,
                "parent_run_id": None,
                "replay_of_id": None,
            },
            "version": {
                "number": version.number,
                "hash": version.definition_hash,
                "semantics_version": version.semantics_version,
            },
            "steps": [
                _step(
                    "load",
                    status="RETRYING",
                    error_category="UNAVAILABLE",
                    error_code="HTTP_503",
                    http_status=503,
                    retry_delay_ms=10_000,
                ),
                _step("load", attempt=2, at_ms=10_000, http_status=200, next_step="decide"),
                _step("decide", at_ms=10_000, next_step="wait", case=1, checks="100"),
                _step("wait", at_ms=15_000, next_step="again"),
            ],
            "branches": [],
            "signals": [{"name": "go", "received_ms": 15_000, "consumed_ms": 15_000}],
            "controls": [
                {
                    "action": "CANCEL",
                    "at_ms": 20_000,
                    "actor_kind": hooks.OPERATOR.kind,
                    "actor_id": hooks.OPERATOR.id,
                    "reason": reason,
                    "status_before": "WAITING",
                }
            ],
        }
    }


def test_names_the_run_that_started_it(client, make_flow, start, settle):
    aside = {"type": "action", "action": "test.unwrite", "detach": True, "next": "e"}
    parent = start(make_flow({"start": "aside", "steps": {"aside": aside, **SIMPLE["steps"]}}))
    settle()
    child = FlowRun.objects.get(parent_run=parent)

    response = _get(client, child.pk)

    assert response.status_code == 200
    started_by = response.json()["trail"]["started_by"]
    assert (started_by["trigger"], started_by["parent_run_id"]) == ("DETACHED", str(parent.pk))


def test_open_run_has_no_trail_yet(client, make_flow, start, settle):
    steps = {"wait": _wait_for("go", "e"), **SIMPLE["steps"]}
    run = start(make_flow({"start": "wait", "steps": steps}))
    settle()
    run.refresh_from_db()
    assert run.status == RunStatus.WAITING

    response = _get(client, run.pk)

    assert (response.status_code, response.json()) == (404, NO_TRAIL)


def test_unknown_run_gets_the_same_answer(client, db):
    response = _get(client, uuid.uuid4())

    assert (response.status_code, response.json()) == (404, NO_TRAIL)


@pytest.mark.parametrize(
    ("_case", "token", "scope_resolver", "status", "refusal"),
    [
        ("nobody", None, "acme_scope", 401, UNAUTHENTICATED),
        ("starter_of_the_run", "viewer", "acme_scope", 403, DENIED),
        ("author", "staff", "acme_scope", 403, DENIED),
        ("operator", "operator", "acme_scope", 403, DENIED),
        ("approver", "approver", "acme_scope", 403, DENIED),
        ("auditor", "auditor", "acme_scope", 200, None),
        ("auditor_of_another_scope", "auditor", "other_scope", 404, NO_TRAIL),
    ],
)
def test_authorization(client, make_flow, start, _case, token, scope_resolver, status, refusal):
    run = start(make_flow(SIMPLE), principal=hooks.VIEWER)
    assert FlowAudit.objects.get().run_id == run.pk

    with override_settings(RULE_ENGINE_SCOPE_RESOLVER=f"tests.hooks.{scope_resolver}"):
        response = _get(client, run.pk, token)

    assert response.status_code == status
    if refusal is None:
        assert response.json()["trail"]["run_id"] == str(run.pk)
    else:
        assert response.json() == refusal


@pytest.mark.parametrize("token", ["viewer", "staff", "operator", "approver"])
def test_refusal_does_not_tell_whether_the_run_exists(client, db, token):
    with CaptureQueriesContext(connection) as queries:
        response = _get(client, uuid.uuid4(), token)

    assert (response.status_code, response.json()) == (403, DENIED)
    assert len(queries) == 0


def test_permission_is_a_setting(client, make_flow, start):
    run = start(make_flow(SIMPLE))

    with override_settings(RULE_ENGINE_AUDIT_PERMISSION="host.compliance"):
        response = _get(client, run.pk)

    assert (response.status_code, response.json()) == (403, DENIED)


def test_trail_is_readable_after_the_run_and_its_flow_are_deleted(client, make_flow, start):
    flow = make_flow(SIMPLE)
    run = start(flow)
    before = _get(client, run.pk).json()
    pk = run.pk
    run.delete()
    flow.versions.all().delete()  # they protect the flow
    flow.delete()

    with CaptureQueriesContext(connection) as queries:
        response = _get(client, pk)

    assert (response.status_code, response.json()) == (200, before)
    assert before["trail"]["flow"] == flow.slug
    assert len(queries) == 1


def test_only_reading_is_possible(client, make_flow, start):
    run = start(make_flow(SIMPLE))

    response = client.delete(
        f"/flows/audit/runs/{run.pk}/", headers={"Authorization": "Bearer auditor"}
    )

    assert response.status_code == 405
    assert FlowAudit.objects.get().run_id == run.pk
