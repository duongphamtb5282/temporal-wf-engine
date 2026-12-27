import json

import pytest

from flow_common.errors import PublishError
from flow_core.execution import service
from flow_core.models import FlowStepRun, RunStatus, StepStatus
from flow_integrations.secrets import set_secret

from .fakes import FakeSender, HttpNetworkError, HttpTimeout, json_response


def _flow(method="GET", retry=None, extra=None):
    step = {
        "type": "request",
        "connector": "shop",
        "kind": "rest",
        "method": method,
        "path": "/api/orders/{order_id}",
        "path_params": {"order_id": "$.input.order_id"},
        "save": {"status": "$.response.body.status"},
        "retry": retry or {},
        "next": "done",
        **(extra or {}),
    }
    return {
        "input": {"fields": [{"name": "order_id", "type": "string", "required": True}]},
        "output": {"status": "$.vars.status"},
        "start": "call",
        "steps": {"call": step, "done": {"type": "end", "outcome": "ok"}},
    }


RETRY = {"max_attempts": 4, "initial_delay_seconds": 10, "jitter": 0}


def test_request_sends_auth_and_idempotency_headers(connector, make_flow, start, settle):
    flow = make_flow(_flow())
    FakeSender.push(json_response(200, {"status": "shipped"}))

    run = start(flow, {"order_id": "o 1/2"})
    settle()
    run.refresh_from_db()

    request = FakeSender.calls[0]
    assert request.url == "https://shop.example.com/api/orders/o%201%2F2"
    assert request.headers["Authorization"] == "Bearer s3cret"
    assert request.headers["Idempotency-Key"] == f"{run.pk}::call"
    assert run.status == RunStatus.SUCCEEDED
    assert run.output == {"status": "shipped"}


def test_retry_waits_in_the_database_then_succeeds(
    connector, make_flow, start, settle, time_travel
):
    flow = make_flow(_flow(retry=RETRY))
    FakeSender.push(json_response(503, {}))
    FakeSender.push(json_response(200, {"status": "shipped"}))

    run = start(flow, {"order_id": "o1"})
    settle()
    run.refresh_from_db()
    assert run.status == RunStatus.WAITING
    assert len(FakeSender.calls) == 1

    time_travel(11)
    settle()
    run.refresh_from_db()

    assert run.status == RunStatus.SUCCEEDED
    assert len(FakeSender.calls) == 2
    keys = {call.headers["Idempotency-Key"] for call in FakeSender.calls}
    assert len(keys) == 1
    statuses = list(FlowStepRun.objects.filter(run=run).values_list("status", "attempt"))
    assert statuses == [
        (StepStatus.RETRYING, 1),
        (StepStatus.SUCCEEDED, 2),
        (StepStatus.SUCCEEDED, 1),
    ]


def test_retry_after_header_sets_the_delay(connector, make_flow, start, settle, time_travel):
    flow = make_flow(_flow(retry={**RETRY, "initial_delay_seconds": 1}))
    FakeSender.push(json_response(429, {}, {"retry-after": "30"}))
    FakeSender.push(json_response(200, {"status": "ok"}))

    run = start(flow, {"order_id": "o1"})
    settle()
    time_travel(20)
    settle()
    run.refresh_from_db()
    assert run.status == RunStatus.WAITING

    time_travel(11)
    settle()
    run.refresh_from_db()

    assert run.status == RunStatus.SUCCEEDED


def test_attempts_are_capped(connector, make_flow, start, settle, time_travel):
    flow = make_flow(_flow(retry={**RETRY, "max_attempts": 2}))
    FakeSender.default = json_response(503, {})

    run = start(flow, {"order_id": "o1"})
    settle()
    time_travel(60)
    settle()
    run.refresh_from_db()

    assert len(FakeSender.calls) == 2
    assert run.status == RunStatus.FAILED
    assert run.error_code == "HTTP_503"
    assert run.error_category == "UNAVAILABLE"


def test_unsafe_method_is_not_retried_after_a_server_error(connector, make_flow, start, settle):
    flow = make_flow(_flow(method="POST", retry=RETRY, extra={"body": {"id": "$.input.order_id"}}))
    FakeSender.push(json_response(503, {}))

    run = start(flow, {"order_id": "o1"})
    settle()
    run.refresh_from_db()

    assert len(FakeSender.calls) == 1
    assert json.loads(FakeSender.calls[0].body) == {"id": "o1"}
    assert run.status == RunStatus.FAILED


@pytest.mark.parametrize(
    ("_case", "error", "expected_calls"),
    [
        ("connection_never_opened", HttpNetworkError("refused", request_sent=False), 2),
        ("dropped_after_send", HttpNetworkError("reset", request_sent=True), 1),
        ("timeout", HttpTimeout("slow"), 1),
    ],
)
def test_unsafe_method_retries_only_when_request_was_not_sent(
    connector, make_flow, start, settle, time_travel, _case, error, expected_calls
):
    flow = make_flow(_flow(method="POST", retry=RETRY, extra={"body": {"id": "x"}}))
    FakeSender.push(error)
    FakeSender.push(json_response(200, {"status": "ok"}))

    run = start(flow, {"order_id": "o1"})
    settle()
    time_travel(11)
    settle()

    assert len(FakeSender.calls) == expected_calls
    run.refresh_from_db()
    assert run.status == (RunStatus.SUCCEEDED if expected_calls == 2 else RunStatus.FAILED)


def test_error_map_and_on_error_routing(connector, make_flow, start, settle):
    definition = _flow(
        extra={"error_map": {"404": "ORDER_MISSING"}, "on_error": {"ORDER_MISSING": "gone"}}
    )
    definition["steps"]["gone"] = {"type": "end", "outcome": "missing"}
    flow = make_flow(definition)
    FakeSender.push(json_response(404, {}))

    run = start(flow, {"order_id": "o1"})
    settle()
    run.refresh_from_db()

    assert run.status == RunStatus.SUCCEEDED
    assert run.outcome == "missing"


def test_poll_until_condition_clears(connector, make_flow, start, settle, time_travel):
    definition = _flow(
        retry={
            **RETRY,
            "retry_when": {"ref": "$.response.body.status", "op": "eq", "value": "pending"},
        }
    )
    flow = make_flow(definition)
    FakeSender.push(json_response(200, {"status": "pending"}))
    FakeSender.push(json_response(200, {"status": "done"}))

    run = start(flow, {"order_id": "o1"})
    settle()
    time_travel(11)
    settle()
    run.refresh_from_db()

    assert run.status == RunStatus.SUCCEEDED
    assert run.output == {"status": "done"}


def test_graphql_errors_fail_the_step(connector, make_flow, start, settle):
    definition = {
        "start": "q",
        "steps": {
            "q": {
                "type": "request",
                "connector": "shop",
                "kind": "graphql",
                "path": "/api/graphql/",
                "document": "query { me { id } }",
                "next": "done",
            },
            "done": {"type": "end", "outcome": "ok"},
        },
    }
    flow = make_flow(definition)
    FakeSender.push(
        json_response(
            200, {"data": None, "errors": [{"message": "x", "extensions": {"code": "NOT_FOUND"}}]}
        )
    )

    run = start(flow, {})
    settle()
    run.refresh_from_db()

    assert json.loads(FakeSender.calls[0].body) == {"query": "query { me { id } }", "variables": {}}
    assert run.status == RunStatus.FAILED
    assert run.error_code == "NOT_FOUND"
    assert run.error_category == "NOT_FOUND"


def test_oauth_token_is_fetched_once_and_cached(db, scope, make_flow, start, settle):
    set_secret(scope, "client-secret", "shh")
    service.save_connector(
        scope,
        "shop",
        base_url="https://shop.example.com",
        allowed_methods=["GET"],
        allowed_path_prefixes=["/api/"],
        auth_profiles={
            "default": {
                "type": "oauth2_client_credentials",
                "token_url": "https://auth.example.com/token",
                "client_id": "cid",
                "client_secret_ref": "client-secret",
            }
        },
    )
    flow = make_flow(_flow())
    FakeSender.push(json_response(200, {"access_token": "tok", "expires_in": 3600}))
    FakeSender.default = json_response(200, {"status": "ok"})

    start(flow, {"order_id": "a"})
    start(flow, {"order_id": "b"})
    settle()

    token_calls = [call for call in FakeSender.calls if call.url.endswith("/token")]
    api_calls = [call for call in FakeSender.calls if "/api/" in call.url]
    assert len(token_calls) == 1
    assert [call.headers["Authorization"] for call in api_calls] == ["Bearer tok", "Bearer tok"]


def test_a_connector_that_requires_auth_rejects_an_anonymous_profile(db, make_flow):
    set_secret("acme", "shop-token", "s3cret")
    service.save_connector(
        "acme",
        "open-shop",
        base_url="https://shop.example.com",
        allowed_methods=["GET"],
        allowed_path_prefixes=["/api/"],
        auth_profiles={"open": {"type": "none"}},
    )
    definition = _flow(extra={"connector": "open-shop", "auth": "open"})

    with pytest.raises(PublishError) as error:
        make_flow(definition)

    assert error.value.errors == ['steps.call: connector "open-shop" requires an auth profile']


def test_a_public_connector_may_omit_auth(db, make_flow, start, settle):
    service.save_connector(
        "acme",
        "public",
        base_url="https://shop.example.com",
        allowed_methods=["GET"],
        allowed_path_prefixes=["/api/"],
        auth_profiles={},
        require_auth=False,
    )
    flow = make_flow(_flow(extra={"connector": "public", "path": "/api/items"}))
    FakeSender.push(json_response(200, {"status": "ok"}))

    run = start(flow, {"order_id": "o-1"})
    settle()

    run.refresh_from_db(fields=("status",))
    assert run.status == RunStatus.SUCCEEDED
    assert FakeSender.calls[-1].headers.get("Authorization") is None
