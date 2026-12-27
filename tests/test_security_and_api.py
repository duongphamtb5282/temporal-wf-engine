import json
import uuid

import pytest

from flow_common.errors import IdempotencyConflict
from flow_common.principal import Principal
from flow_core.domain.schema.definition import RetryPolicy, parse_definition
from flow_core.domain.schema.manifest import build_manifest, diff_manifests
from flow_core.execution import service
from flow_core.models import FlowRun, FlowSecret, FlowSignal, RunStatus
from flow_integrations.http.retry import Outcome, decide_retry
from flow_integrations.http.sender import BlockedDestination, RequestsSender, SendRequest
from flow_integrations.secrets import SecretInUse, delete_secret, resolve_secret, set_secret

from .fakes import FakeSender


def _request(path, **extra):
    return {
        "input": {"fields": [{"name": "part", "type": "string", "required": True}]},
        "start": "call",
        "steps": {
            "call": {
                "type": "request",
                "connector": "shop",
                "kind": "rest",
                "method": "GET",
                "path": path,
                "path_params": {"part": "$.input.part"},
                "next": "done",
                **extra,
            },
            "done": {"type": "end", "outcome": "ok"},
        },
    }


@pytest.mark.parametrize(
    ("_case", "value", "expected_suffix"),
    [
        ("query", "x?admin=1", "x%3Fadmin%3D1"),
        ("fragment", "x#y", "x%23y"),
        ("slash", "a/b", "a%2Fb"),
    ],
)
def test_path_value_is_quoted_into_one_segment(
    connector, make_flow, start, settle, _case, value, expected_suffix
):
    flow = make_flow(_request("/api/items/{part}"))

    run = start(flow, {"part": value})
    settle()
    run.refresh_from_db()

    assert run.status == RunStatus.SUCCEEDED
    assert [call.url for call in FakeSender.calls] == [
        f"https://shop.example.com/api/items/{expected_suffix}"
    ]


def test_dot_dot_value_is_blocked_before_sending(connector, make_flow, start, settle):
    flow = make_flow(_request("/api/{part}"))

    run = start(flow, {"part": ".."})
    settle()
    run.refresh_from_db()

    assert FakeSender.calls == []
    assert run.status == RunStatus.FAILED
    assert run.error_code == "REQUEST_BLOCKED"


def test_secret_is_encrypted_at_rest_and_resolves(db, scope):
    set_secret(scope, "k", "plain-value")

    stored = FlowSecret.objects.get(scope=scope, name="k")

    assert "plain-value" not in stored.ciphertext
    assert resolve_secret(scope, "k") == "plain-value"


def test_secret_in_use_cannot_be_deleted(connector, scope):
    with pytest.raises(SecretInUse):
        delete_secret(scope, "shop-token")

    assert FlowSecret.objects.filter(scope=scope, name="shop-token").exists() is True


def test_connector_with_missing_secret_is_rejected(db, scope):
    with pytest.raises(service.ConnectorError) as error:
        service.save_connector(
            scope,
            "bad",
            base_url="https://x.example.com",
            allowed_methods=["GET"],
            allowed_path_prefixes=["/"],
            auth_profiles={"default": {"type": "bearer", "token_ref": "absent"}},
        )

    assert error.value.errors == ["default: secret not found for token_ref"]


def test_sender_refuses_plain_http_and_private_hosts(settings):
    settings.RULE_ENGINE_ALLOW_INSECURE_HTTP = False
    settings.RULE_ENGINE_ALLOW_PRIVATE_NETWORKS = False

    with pytest.raises(BlockedDestination):
        RequestsSender().send(SendRequest(method="GET", url="http://example.com/"))
    with pytest.raises(BlockedDestination):
        RequestsSender().send(SendRequest(method="GET", url="https://127.0.0.1/"))


def test_retry_decision_caps_delay_and_honours_retry_after():
    policy = RetryPolicy(max_attempts=5, initial_delay_seconds=1, max_delay_seconds=20, jitter=0)

    waited = decide_retry(
        policy,
        attempt=1,
        outcome=Outcome(kind="response", status=429, headers={"retry-after": "500"}),
        method="GET",
        idempotent=False,
    )
    backoff = decide_retry(
        policy,
        attempt=3,
        outcome=Outcome(kind="response", status=503),
        method="GET",
        idempotent=False,
    )

    assert waited.delay_seconds == 20
    assert backoff.delay_seconds == 4


def test_manifest_diff_flags_breaking_changes_only():
    base = {
        "input": {"fields": [{"name": "a", "type": "string", "required": True}]},
        "start": "e",
        "steps": {"e": {"type": "end", "outcome": "ok"}},
    }
    optional_added = {
        **base,
        "input": {
            "fields": [
                {"name": "a", "type": "string", "required": True},
                {"name": "b", "type": "string"},
            ]
        },
    }
    required_added = {
        **base,
        "input": {
            "fields": [
                {"name": "a", "type": "string", "required": True},
                {"name": "b", "type": "string", "required": True},
            ]
        },
    }
    old = build_manifest(parse_definition(base))

    assert diff_manifests(old, build_manifest(parse_definition(optional_added))) == []
    assert diff_manifests(old, build_manifest(parse_definition(required_added))) == [
        "input required field added: b"
    ]


# ----------------------------------------------------------------------------- HTTP API


def _post(client, url, data, token="staff"):
    return client.post(
        url,
        data=json.dumps(data),
        content_type="application/json",
        headers={"Authorization": f"Bearer {token}"} if token else {},
    )


def test_api_rejects_unauthenticated_callers(client, make_flow):
    flow = make_flow({"start": "e", "steps": {"e": {"type": "end", "outcome": "ok"}}})

    response = _post(client, f"/flows/flows/{flow.slug}/runs/", {}, token=None)

    assert response.status_code == 401
    assert response.json() == {"error": {"code": "UNAUTHENTICATED", "message": "Unauthenticated."}}


def test_api_runs_a_flow_and_hides_sensitive_input(client, make_flow):
    flow = make_flow(
        {
            "input": {
                "fields": [
                    {"name": "card", "type": "string", "required": True, "sensitive": True},
                    {"name": "name", "type": "string", "required": True},
                ]
            },
            "start": "e",
            "steps": {"e": {"type": "end", "outcome": "ok"}},
        }
    )

    response = _post(
        client, f"/flows/flows/{flow.slug}/runs/", {"input": {"card": "4242", "name": "Ann"}}
    )
    body = response.json()["run"]
    fetched = client.get(
        f"/flows/runs/{body['id']}/", headers={"Authorization": "Bearer staff"}
    ).json()["run"]

    assert response.status_code == 200
    assert body["status"] == RunStatus.SUCCEEDED
    assert body["input"] == {"card": "***", "name": "Ann"}
    assert fetched["input"] == {"card": "***", "name": "Ann"}


def test_api_reports_validation_errors(client, make_flow):
    flow = make_flow(
        {
            "input": {"fields": [{"name": "n", "type": "integer", "required": True}]},
            "start": "e",
            "steps": {"e": {"type": "end", "outcome": "ok"}},
        }
    )

    response = _post(client, f"/flows/flows/{flow.slug}/runs/", {"input": {"n": "x"}})

    assert response.status_code == 400
    assert response.json()["error"]["code"] == "INVALID_INPUT"
    assert [item["field"] for item in response.json()["error"]["errors"]] == ["n"]


AUTHOR = frozenset({"rule_engine.author"})
OPERATE = frozenset({"rule_engine.operate"})
RUN_ONLY = frozenset({"flows.run"})
STARTER_ID = "7"


@pytest.fixture
def get_as(client, settings):
    """GET an engine URL as a principal (None is not signed in) of a scope."""

    def get(url, principal, scope="acme"):
        settings.RULE_ENGINE_AUTHENTICATOR = lambda request: principal
        settings.RULE_ENGINE_SCOPE_RESOLVER = lambda request, principal: scope
        return client.get(url)

    return get


@pytest.fixture
def private_run(make_flow, start):
    """A finished run of ``user:7`` with a sensitive and a plain input value."""
    flow = make_flow(
        {
            "input": {
                "fields": [
                    {"name": "card", "type": "string", "required": True, "sensitive": True},
                    {"name": "name", "type": "string", "required": True},
                ]
            },
            "output": {"greeting": "$.input.name"},
            "start": "e",
            "steps": {"e": {"type": "end", "outcome": "ok"}},
        }
    )
    starter = Principal(kind="user", id=STARTER_ID, permissions=RUN_ONLY)
    return start(flow, {"card": "4242", "name": "Ann"}, principal=starter)


@pytest.mark.parametrize(
    ("_case", "reader"),
    [
        ("starter", Principal(kind="user", id=STARTER_ID)),
        ("author", Principal(kind="user", id="1", permissions=AUTHOR)),
        ("operator", Principal(kind="user", id="3", permissions=OPERATE)),
    ],
)
def test_run_is_readable_by_its_starter_authors_and_operators(get_as, private_run, _case, reader):
    response = get_as(f"/flows/runs/{private_run.pk}/", reader)

    assert response.status_code == 200
    run = response.json()["run"]
    assert run["id"] == str(private_run.pk)
    assert run["output"] == private_run.output
    assert run["input"] == {"card": "***", "name": "Ann"}


UNAUTHENTICATED = {"error": {"code": "UNAUTHENTICATED", "message": "Unauthenticated."}}
FORBIDDEN = {"error": {"code": "FORBIDDEN", "message": "Permission denied."}}
RUN_NOT_FOUND = {"error": {"code": "NOT_FOUND", "message": "Run not found."}}


@pytest.mark.parametrize(
    ("_case", "reader", "scope", "status", "body"),
    [
        ("not_signed_in", None, "acme", 401, UNAUTHENTICATED),
        (
            "same_scope_without_permission",
            Principal(kind="user", id="2", permissions=RUN_ONLY),
            "acme",
            403,
            FORBIDDEN,
        ),
        (
            "other_kind_with_the_starters_id",
            Principal(kind="app", id=STARTER_ID, permissions=RUN_ONLY),
            "acme",
            403,
            FORBIDDEN,
        ),
        (
            "author_of_another_scope",
            Principal(kind="user", id="1", permissions=AUTHOR),
            "other",
            404,
            RUN_NOT_FOUND,
        ),
        (
            "operator_of_another_scope",
            Principal(kind="user", id="3", permissions=OPERATE),
            "other",
            404,
            RUN_NOT_FOUND,
        ),
        ("starter_in_another_scope", Principal("user", STARTER_ID), "other", 404, RUN_NOT_FOUND),
    ],
)
def test_run_is_hidden_from_everyone_else(get_as, private_run, _case, reader, scope, status, body):
    """The whole body is compared, so no run data can be part of the answer."""
    response = get_as(f"/flows/runs/{private_run.pk}/", reader, scope)

    assert response.status_code == status
    assert response.json() == body


def test_run_without_a_recorded_starter_is_not_readable_by_a_reader_without_id(
    get_as, make_flow, start
):
    nobody = Principal(kind="", id="", permissions=RUN_ONLY)
    flow = make_flow({"start": "e", "steps": {"e": {"type": "end", "outcome": "ok"}}})
    run = start(flow, principal=nobody)

    response = get_as(f"/flows/runs/{run.pk}/", nobody)

    assert response.status_code == 403
    assert response.json() == FORBIDDEN


def test_unknown_run_answers_like_a_run_of_another_scope(get_as, db):
    author = Principal(kind="user", id="1", permissions=AUTHOR)

    response = get_as(f"/flows/runs/{uuid.uuid4()}/", author)

    assert response.status_code == 404
    assert response.json() == RUN_NOT_FOUND


@pytest.mark.parametrize("path", ["runs/", "runs/{run}/steps/", "runs/{run}/trace/"])
def test_starter_without_author_permission_cannot_read_lists_steps_or_trace(
    get_as, private_run, path
):
    starter = Principal(kind="user", id=STARTER_ID, permissions=RUN_ONLY)

    response = get_as("/flows/" + path.format(run=private_run.pk), starter)

    assert response.status_code == 403
    assert response.json() == FORBIDDEN


KEY = "order-1"
KEY_TAKEN = "The idempotency key was used by another caller."


@pytest.fixture
def greeting_flow(make_flow):
    return make_flow(
        {
            "input": {"fields": [{"name": "name", "type": "string", "required": True}]},
            "output": {"greeting": "$.input.name"},
            "start": "e",
            "steps": {"e": {"type": "end", "outcome": "ok"}},
        }
    )


@pytest.mark.parametrize(("_case", "name"), [("same_input", "Ann"), ("other_input", "Bob")])
def test_start_with_another_callers_idempotency_key_returns_no_run_data(
    client, greeting_flow, start, _case, name
):
    """Both inputs get one answer, so a caller cannot probe what the other run was given."""
    first = start(greeting_flow, {"name": "Ann"}, idempotency_key=KEY)

    response = _post(
        client,
        f"/flows/flows/{greeting_flow.slug}/runs/",
        {"input": {"name": name}, "idempotency_key": KEY},
        token="viewer",
    )

    assert response.status_code == 409
    assert response.json() == {"error": {"code": "IDEMPOTENCY_CONFLICT", "message": KEY_TAKEN}}
    assert FlowRun.objects.get().pk == first.pk


def test_start_that_loses_the_race_for_a_key_returns_no_run_data(greeting_flow, start, monkeypatch):
    """The other caller's run appears after the lookup and before the insert."""
    data = {"name": "Ann"}
    resolve_trace = service._resolve_trace
    winners = []

    def other_caller_wins(*args):
        monkeypatch.setattr(service, "_resolve_trace", resolve_trace)
        winners.append(start(greeting_flow, data, idempotency_key=KEY))
        return resolve_trace(*args)

    monkeypatch.setattr(service, "_resolve_trace", other_caller_wins)
    loser = Principal(kind="user", id="2", permissions=RUN_ONLY)

    with pytest.raises(IdempotencyConflict) as refused:
        start(greeting_flow, data, idempotency_key=KEY, principal=loser)

    assert refused.value.message == KEY_TAKEN
    assert [FlowRun.objects.get().pk] == [run.pk for run in winners]


def test_author_repeating_another_callers_start_gets_that_run(greeting_flow, start):
    data = {"name": "Ann"}
    first = start(greeting_flow, data, idempotency_key=KEY)
    author = Principal(kind="user", id="1", permissions=RUN_ONLY | AUTHOR)

    assert start(greeting_flow, data, idempotency_key=KEY, principal=author).pk == first.pk


def _wait(signal, next_step, send_permission):
    return {
        "type": "await_signal",
        "signal": signal,
        "send_permission": send_permission,
        "next": next_step,
    }


@pytest.fixture
def two_approvals(make_flow):
    """Waits for ``approval``, then for ``audit``. Each has its own send permission."""
    return make_flow(
        {
            "start": "first",
            "steps": {
                "first": _wait("approval", "second", "flows.approve"),
                "second": _wait("audit", "e", "flows.audit"),
                "e": {"type": "end", "outcome": "ok"},
            },
        }
    )


@pytest.mark.parametrize("finished", [False, True])
@pytest.mark.parametrize(
    ("_case", "permissions", "signal"),
    [
        ("may_send_nothing", RUN_ONLY, "approval"),
        ("may_send_nothing_unknown_signal", RUN_ONLY, "other"),
        ("may_send_only_the_other_signal", frozenset({"flows.audit"}), "approval"),
    ],
)
def test_refused_signal_does_not_show_whether_the_run_has_finished(
    client, settings, two_approvals, start, _case, permissions, signal, finished
):
    sender = Principal(kind="user", id="2", permissions=permissions)
    settings.RULE_ENGINE_AUTHENTICATOR = lambda request: sender
    run = start(two_approvals)
    if finished:
        FlowRun.objects.filter(pk=run.pk).update(status=RunStatus.SUCCEEDED)

    response = _post(client, f"/flows/runs/{run.pk}/signals/{signal}/", {})

    assert response.status_code == 403
    assert response.json() == FORBIDDEN
    assert FlowSignal.objects.exists() is False


@pytest.mark.parametrize("send_permission", [None, "", "flows.run"])
def test_permitted_sender_is_told_that_the_run_has_finished(
    client, make_flow, start, send_permission
):
    """The one thing a sender who may not read the run learns: the signal came too late."""
    flow = make_flow(
        {
            "start": "wait",
            "steps": {
                "wait": _wait("approval", "e", send_permission),
                "e": {"type": "end", "outcome": "ok"},
            },
        }
    )
    run = start(flow)
    FlowRun.objects.filter(pk=run.pk).update(status=RunStatus.SUCCEEDED)

    response = _post(client, f"/flows/runs/{run.pk}/signals/approval/", {}, token="viewer")

    assert response.status_code == 400
    assert response.json() == {
        "error": {"code": "INVALID_SIGNAL", "message": "The run has finished."}
    }
    assert FlowSignal.objects.exists() is False


@pytest.mark.parametrize("finished", [False, True])
def test_invalid_signal_does_not_show_whether_the_run_has_finished(
    client, make_flow, start, finished
):
    """Otherwise a sender could keep asking without ever delivering a signal."""
    wait = _wait("approval", "e", None)
    wait["payload"] = {"fields": [{"name": "by", "type": "string", "required": True}]}
    flow = make_flow(
        {"start": "wait", "steps": {"wait": wait, "e": {"type": "end", "outcome": "ok"}}}
    )
    run = start(flow)
    if finished:
        FlowRun.objects.filter(pk=run.pk).update(status=RunStatus.SUCCEEDED)

    response = _post(client, f"/flows/runs/{run.pk}/signals/approval/", {}, token="viewer")

    assert response.status_code == 400
    assert response.json()["error"]["code"] == "INVALID_INPUT"
    assert [error["field"] for error in response.json()["error"]["errors"]] == ["by"]
    assert FlowSignal.objects.exists() is False


def test_reader_without_send_permission_is_told_that_a_signal_is_unknown(
    client, two_approvals, start
):
    run = start(two_approvals)

    response = _post(client, f"/flows/runs/{run.pk}/signals/other/", {}, token="operator")

    assert response.status_code == 400
    assert response.json() == {
        "error": {
            "code": "INVALID_SIGNAL",
            "message": "The flow does not wait for signal other.",
        }
    }
