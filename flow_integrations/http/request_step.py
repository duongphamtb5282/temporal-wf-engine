"""Execute one REST or GraphQL call described by a ``RequestSpec``.

The step supplies a path, never a host. The connector owns the host, the allowed methods and
path prefixes, and the auth profiles. Every path value is quoted, so a value cannot add
segments or query strings.
"""

import json
import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Any
from urllib.parse import quote

from flow_common import conf
from flow_common.errors import ErrorCategory, Failure
from flow_core.domain.schema.definition import RequestSpec
from flow_core.domain.semantics.conditions import ConditionError, evaluate_condition
from flow_core.domain.semantics.paths import ReferenceMissing, resolve_structure
from flow_core.models import FlowConnector

from . import auth as auth_module
from .retry import Outcome, status_category
from .sender import (
    BlockedDestination,
    HttpError,
    HttpNetworkError,
    HttpResponse,
    HttpTimeout,
    SendRequest,
)

CONNECTOR_UNAVAILABLE = "CONNECTOR_UNAVAILABLE"
REQUEST_BLOCKED = "REQUEST_BLOCKED"
REQUEST_INVALID = "REQUEST_INVALID"
RESPONSE_TOO_LARGE = "RESPONSE_TOO_LARGE"
RETRY_EXHAUSTED = "RETRY_EXHAUSTED"
GRAPHQL_ERROR = "GRAPHQL_ERROR"


@dataclass
class RequestResult:
    ok: bool
    response: dict[str, Any] | None = None
    failure: Failure | None = None
    outcome: Outcome | None = None
    http_status: int | None = None
    duration_ms: int = 0
    sent: bool = False


def get_sender():
    hook = conf.get_hook("HTTP_SENDER")
    return hook() if isinstance(hook, type) else hook


def _failure(code: str, category: ErrorCategory) -> RequestResult:
    return RequestResult(ok=False, failure=Failure(code, category))


def _build_path(template: str, params: dict[str, Any]) -> str:
    quoted = {key: quote(str(value), safe="") for key, value in params.items()}
    return template.format(**quoted)


def _stringify(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def accepts(spec: RequestSpec, status: int) -> bool:
    if spec.expect_status is not None:
        return status in spec.expect_status
    return 200 <= status < 300


def _parse_body(response: HttpResponse) -> Any:
    if not response.body:
        return None
    if "json" in response.headers.get("content-type", ""):
        try:
            return json.loads(response.body)
        except ValueError:
            return None
    return response.body.decode("utf-8", errors="replace")


def _graphql_errors(body: Any) -> list[dict[str, Any]]:
    if isinstance(body, dict) and isinstance(body.get("errors"), list):
        return [error for error in body["errors"] if isinstance(error, dict)]
    return []


def _graphql_code(error: dict[str, Any]) -> str:
    extensions = error.get("extensions")
    if isinstance(extensions, dict) and extensions.get("code"):
        return str(extensions["code"])
    return GRAPHQL_ERROR


def _mapped_code(spec: RequestSpec, default: str, *keys: str) -> str:
    for key in keys:
        if key in spec.error_map:
            return spec.error_map[key]
    return default


def execute_request(
    spec: RequestSpec,
    *,
    context: dict[str, Any],
    scope: str,
    idempotency_key: str,
    seconds_remaining: float,
    attempt: int = 1,
    max_attempts: int = 1,
    traceparent: str = "",
    before_send: Callable[[], None] | None = None,
) -> RequestResult:
    """Run one attempt. ``context`` holds ``input``, ``vars`` and ``response`` roots.

    ``before_send`` is called when nothing but the call itself is left to do. If it raises, the
    request is not sent."""
    connector = FlowConnector.objects.filter(scope=scope, name=spec.connector, enabled=True).first()
    if connector is None:
        return _failure(CONNECTOR_UNAVAILABLE, ErrorCategory.INTERNAL)
    if spec.method not in connector.allowed_methods:
        return _failure(REQUEST_BLOCKED, ErrorCategory.INTERNAL)

    try:
        params = resolve_structure(spec.path_params, context)
        path = _build_path(spec.path or "", params)
        query = resolve_structure(spec.query, context)
        header_values = resolve_structure(spec.headers, context)
        payload = resolve_structure(spec.body, context)
        variables = resolve_structure(spec.variables, context)
    except (ReferenceMissing, KeyError, IndexError):
        return _failure(REQUEST_INVALID, ErrorCategory.VALIDATION)

    if (
        ".." in path
        or "//" in path
        or "?" in path
        or "#" in path
        or not path.startswith("/")
        or not any(path.startswith(prefix) for prefix in connector.allowed_path_prefixes)
    ):
        return _failure(REQUEST_BLOCKED, ErrorCategory.INTERNAL)

    profile_name = spec.auth or "default"
    if profile_name in connector.auth_profiles:
        try:
            profile = auth_module.parse_profile(connector.auth_profiles[profile_name])
        except ValueError:
            return _failure(REQUEST_BLOCKED, ErrorCategory.INTERNAL)
    elif spec.auth is None and not connector.require_auth:
        profile = auth_module.NoneProfile(type="none")
    else:
        return _failure(REQUEST_BLOCKED, ErrorCategory.INTERNAL)

    if connector.require_auth and isinstance(profile, auth_module.NoneProfile):
        return _failure(REQUEST_BLOCKED, ErrorCategory.INTERNAL)

    reserved = (
        auth_module.FORBIDDEN_STEP_HEADERS
        | auth_module.profile_header_names(profile)
        | {connector.idempotency_header.lower()}
    )
    headers: dict[str, str] = {
        str(key): _stringify(value) for key, value in connector.default_headers.items()
    }
    for key, value in header_values.items():
        if key.lower() in reserved:
            return _failure(REQUEST_BLOCKED, ErrorCategory.INTERNAL)
        headers[key] = _stringify(value)

    body: bytes | None = None
    if spec.kind == "graphql":
        envelope: dict[str, Any] = {"query": spec.document, "variables": variables}
        if spec.operation_name:
            envelope["operationName"] = spec.operation_name
        body = json.dumps(envelope).encode()
    elif payload is not None:
        body = json.dumps(payload).encode()
    if body is not None:
        headers["Content-Type"] = "application/json"
    if connector.idempotency_header:
        headers[connector.idempotency_header] = idempotency_key
    if traceparent:
        headers["traceparent"] = traceparent

    sender = get_sender()
    timeout = max(min(spec.timeout_seconds, connector.max_timeout_seconds, seconds_remaining), 0.1)
    auth_context = auth_module.AuthContext(
        scope=scope,
        connector=connector.name,
        profile_name=profile_name,
        method=spec.method or "POST",
        url=connector.base_url.rstrip("/") + path,
        body=body or b"",
        headers=headers,
        send=sender.send,
        timeout=timeout,
    )
    try:
        auth_module.apply_auth(profile, auth_context)
    except auth_module.AuthFailure as exc:
        return RequestResult(
            ok=False,
            failure=Failure(exc.code, exc.category),
            outcome=Outcome(
                kind="network" if exc.category is ErrorCategory.UNAVAILABLE else "response",
                category=exc.category,
                request_sent=False,
            ),
        )

    request = SendRequest(
        method=auth_context.method,
        url=auth_context.url,
        headers=headers,
        params={key: _stringify(value) for key, value in query.items() if value is not None}
        or None,
        body=body,
        timeout=timeout,
        max_bytes=connector.max_response_bytes,
    )
    if before_send is not None:
        before_send()
    started = time.monotonic()
    try:
        response = sender.send(request)
    except BlockedDestination:
        return _failure(REQUEST_BLOCKED, ErrorCategory.INTERNAL)
    except HttpTimeout:
        return RequestResult(
            ok=False,
            failure=Failure("REQUEST_TIMEOUT", ErrorCategory.UNAVAILABLE),
            outcome=Outcome(kind="timeout", category=ErrorCategory.UNAVAILABLE),
            duration_ms=int((time.monotonic() - started) * 1000),
            sent=True,
        )
    except HttpNetworkError as exc:
        return RequestResult(
            ok=False,
            failure=Failure("NETWORK_ERROR", ErrorCategory.UNAVAILABLE),
            outcome=Outcome(
                kind="network",
                category=ErrorCategory.UNAVAILABLE,
                request_sent=exc.request_sent,
            ),
            duration_ms=int((time.monotonic() - started) * 1000),
            sent=exc.request_sent,
        )
    except HttpError:
        return replace(_failure(REQUEST_BLOCKED, ErrorCategory.INTERNAL), sent=True)
    duration_ms = int((time.monotonic() - started) * 1000)
    result = _classify(
        spec,
        response,
        duration_ms=duration_ms,
        context=context,
        scope=scope,
        connector_name=connector.name,
        profile_name=profile_name,
        profile=profile,
        attempt=attempt,
        max_attempts=max_attempts,
    )
    return replace(result, sent=True)


def _classify(
    spec: RequestSpec,
    response: HttpResponse,
    *,
    duration_ms: int,
    context: dict[str, Any],
    scope: str,
    connector_name: str,
    profile_name: str,
    profile: Any,
    attempt: int,
    max_attempts: int,
) -> RequestResult:
    if response.truncated:
        return RequestResult(
            ok=False,
            failure=Failure(RESPONSE_TOO_LARGE, ErrorCategory.INTERNAL),
            http_status=response.status,
            duration_ms=duration_ms,
        )
    body = _parse_body(response)
    shaped = {"status": response.status, "headers": response.headers, "body": body}
    if not accepts(spec, response.status):
        if response.status == 401 and isinstance(profile, auth_module.OAuth2Profile):
            auth_module.invalidate_token(scope, connector_name, profile_name)
        category = status_category(response.status)
        code = _mapped_code(
            spec, f"HTTP_{response.status}", str(response.status), f"{response.status // 100}xx"
        )
        return RequestResult(
            ok=False,
            response=shaped,
            failure=Failure(code, category),
            outcome=Outcome(
                kind="response",
                status=response.status,
                headers=response.headers,
                body=body,
                category=category,
            ),
            http_status=response.status,
            duration_ms=duration_ms,
        )

    if spec.kind == "graphql":
        errors = _graphql_errors(body)
        if errors and spec.graphql_errors != "ignore":
            has_data = isinstance(body, dict) and body.get("data") is not None
            if spec.graphql_errors == "fail" or not has_data:
                codes = [_graphql_code(error) for error in errors]
                category = (
                    ErrorCategory.NOT_FOUND if codes[0] == "NOT_FOUND" else ErrorCategory.VALIDATION
                )
                code = _mapped_code(spec, codes[0], f"code:{codes[0]}", codes[0])
                return RequestResult(
                    ok=False,
                    response=shaped,
                    failure=Failure(code, category),
                    outcome=Outcome(
                        kind="response",
                        status=response.status,
                        headers=response.headers,
                        body=body,
                        category=category,
                        graphql_codes=codes,
                    ),
                    http_status=response.status,
                    duration_ms=duration_ms,
                )

    if spec.retry.retry_when is not None:
        try:
            still_waiting = evaluate_condition(
                spec.retry.retry_when, {**context, "response": shaped}
            )
        except (ConditionError, ReferenceMissing):
            still_waiting = False
        if still_waiting:
            return RequestResult(
                ok=False,
                response=shaped,
                failure=Failure(RETRY_EXHAUSTED, ErrorCategory.UNAVAILABLE),
                outcome=Outcome(
                    kind="poll", status=response.status, headers=response.headers, body=body
                ),
                http_status=response.status,
                duration_ms=duration_ms,
            )
    return RequestResult(
        ok=True, response=shaped, http_status=response.status, duration_ms=duration_ms
    )
