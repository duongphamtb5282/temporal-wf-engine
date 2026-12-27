import json

import pytest

from rule_engine.models import FlowRun, FlowStepRun

from .fakes import FakeSender, json_response

END = {"type": "end", "outcome": "ok"}


def _call(client, method, url, data=None, token="staff"):
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    kwargs = {"headers": headers}
    if data is not None:
        kwargs.update(data=json.dumps(data), content_type="application/json")
    return getattr(client, method)(url, **kwargs)


@pytest.mark.parametrize(
    ("_case", "token", "expected_status"),
    [
        ("anonymous", None, 401),
        ("without_author_permission", "viewer", 403),
        ("author", "staff", 200),
    ],
)
def test_catalog_requires_author_permission(client, connector, _case, token, expected_status):
    response = _call(client, "get", "/flows/catalog/", token=token)

    assert response.status_code == expected_status
    assert ("actions" in response.json()) is (expected_status == 200)


def test_catalog_lists_actions_and_connectors_without_secrets(client, connector):
    body = _call(client, "get", "/flows/catalog/").json()

    names = [action["name"] for action in body["actions"]]
    reserve = next(action for action in body["actions"] if action["name"] == "test.reserve")
    assert "test.reserve" in names and "inventory.check" in names
    assert reserve["errors"] == ["OUT_OF_STOCK"]
    assert sorted(reserve["input_schema"]["properties"]) == ["quantity", "sku"]
    assert body["connectors"] == [
        {
            "name": "shop",
            "base_url": "https://shop.example.com",
            "allowed_methods": ["GET", "POST", "DELETE"],
            "allowed_path_prefixes": ["/api/"],
            "auth_profiles": ["default", "open"],
            "require_auth": True,
        }
    ]
    assert "s3cret" not in json.dumps(body)


def test_validate_reports_problems(client, db):
    bad = {"start": "a", "steps": {"a": {"type": "delay", "seconds": 1, "next": "zzz"}}}

    body = _call(client, "post", "/flows/validate/", {"definition": bad}).json()

    assert body == {"valid": False, "errors": ["steps.a: unknown step: zzz"]}


def test_author_builds_publishes_and_runs_a_flow(client, connector):
    definition = {
        "input": {"fields": [{"name": "order_id", "type": "string", "required": True}]},
        "output": {"status": "$.vars.status"},
        "start": "call",
        "steps": {
            "call": {
                "type": "request",
                "connector": "shop",
                "kind": "rest",
                "method": "GET",
                "path": "/api/orders/{id}",
                "path_params": {"id": "$.input.order_id"},
                "save": {"status": "$.response.body.status"},
                "next": "done",
            },
            "done": END,
        },
    }
    layout = {"blocks": [{"kind": "request"}]}
    FakeSender.push(json_response(200, {"status": "shipped"}))

    created = _call(client, "post", "/flows/flows/", {"slug": "check-order", "name": "Check"})
    saved = _call(
        client,
        "put",
        "/flows/flows/check-order/draft/",
        {"definition": definition, "layout": layout},
    )
    submitted = _call(client, "post", "/flows/flows/check-order/submit/", {}).json()["version"]
    published = _call(
        client,
        "post",
        "/flows/flows/check-order/approve/",
        {"definition_hash": submitted["definition_hash"]},
        token="approver",
    )
    started = _call(client, "post", "/flows/flows/check-order/runs/", {"input": {"order_id": "o1"}})
    detail = _call(client, "get", "/flows/flows/check-order/").json()

    assert created.status_code == 201
    assert saved.json()["errors"] == []
    assert published.json()["version"]["status"] == "PUBLISHED"
    assert started.status_code == 202
    assert detail["active"]["layout"] == layout
    assert detail["flow"]["active_version"]["number"] == 1


def test_publish_rejects_invalid_draft_with_reasons(client, db, approval_off):
    _call(client, "post", "/flows/flows/", {"slug": "broken"})
    _call(
        client,
        "put",
        "/flows/flows/broken/draft/",
        {
            "definition": {
                "start": "a",
                "steps": {"a": {"type": "delay", "seconds": 1, "next": "x"}},
            }
        },
    )

    response = _call(client, "post", "/flows/flows/broken/publish/", {})

    assert response.status_code == 422
    assert response.json()["error"]["errors"] == ["steps.a: unknown step: x"]


def test_publish_breaking_change_needs_acknowledgement(client, db, approval_off):
    first = {
        "input": {"fields": [{"name": "a", "type": "string"}]},
        "start": "e",
        "steps": {"e": END},
    }
    _call(client, "post", "/flows/flows/", {"slug": "evolving"})
    _call(client, "put", "/flows/flows/evolving/draft/", {"definition": first})
    _call(client, "post", "/flows/flows/evolving/publish/", {})
    _call(
        client,
        "put",
        "/flows/flows/evolving/draft/",
        {"definition": {"start": "e", "steps": {"e": END}}},
    )

    refused = _call(client, "post", "/flows/flows/evolving/publish/", {})
    accepted = _call(
        client, "post", "/flows/flows/evolving/publish/", {"acknowledge_breaking": True}
    )

    assert refused.status_code == 409
    assert refused.json()["error"]["changes"] == ["input field removed: a"]
    assert accepted.json()["version"]["contract_major"] == 2


def test_duplicate_slug_conflicts(client, db):
    _call(client, "post", "/flows/flows/", {"slug": "dup"})

    response = _call(client, "post", "/flows/flows/", {"slug": "dup"})

    assert response.status_code == 409


def test_run_history_and_step_timeline(client, make_flow, start, settle, connector):
    flow = make_flow(
        {
            "start": "call",
            "steps": {
                "call": {
                    "type": "request",
                    "connector": "shop",
                    "kind": "rest",
                    "method": "GET",
                    "path": "/api/x",
                    "next": "done",
                },
                "done": END,
            },
        }
    )
    run = start(flow, {})
    settle()

    listing = _call(client, "get", f"/flows/runs/?flow={flow.slug}").json()["runs"]
    timeline = _call(client, "get", f"/flows/runs/{run.pk}/steps/").json()

    assert [item["id"] for item in listing] == [str(run.pk)]
    assert [(row["step"], row["status"]) for row in timeline["steps"]] == [
        ("call", "SUCCEEDED"),
        ("done", "SUCCEEDED"),
    ]
    assert FlowRun.objects.get(pk=run.pk).status == timeline["run"]["status"]
    assert FlowStepRun.objects.filter(run=run).count() == 2
