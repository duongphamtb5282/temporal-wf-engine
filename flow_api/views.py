"""Minimal JSON endpoints. Authentication and tenancy come from host-project hooks.

``RULE_ENGINE_AUTHENTICATOR(request) -> Principal | None``
``RULE_ENGINE_SCOPE_RESOLVER(request, principal) -> str``
"""

import json
import re
from dataclasses import asdict
from typing import Any
from uuid import UUID

from django.http import HttpRequest, JsonResponse
from django.views.decorators.csrf import csrf_exempt
from django.views.decorators.http import require_http_methods

from flow_common import conf
from flow_common.errors import (
    FlowEngineError,
    FlowErrorCode,
    InvalidDefinition,
    InvalidInput,
    Overloaded,
)
from flow_common.principal import Principal
from flow_core.audit import seal as audit
from flow_core.domain.schema.definition import parse_definition
from flow_core.execution import service
from flow_core.models import FlowAudit, FlowChangeEvent, FlowRun

# Ids that fit into the column
_EVENT_ID = re.compile(r"[0-9]{1,18}", re.ASCII)
_STATUS = {
    FlowErrorCode.INVALID_INPUT: 400,
    FlowErrorCode.NOT_FOUND: 404,
    FlowErrorCode.INACTIVE: 409,
    FlowErrorCode.FORBIDDEN: 403,
    FlowErrorCode.INVALID_MODE: 400,
    FlowErrorCode.CONTRACT_MISMATCH: 409,
    FlowErrorCode.IDEMPOTENCY_CONFLICT: 409,
    FlowErrorCode.UNAUTHENTICATED: 401,
    FlowErrorCode.INVALID_SIGNAL: 400,
    FlowErrorCode.OVERLOADED: 429,
    FlowErrorCode.NOT_CANCELLABLE: 409,
    FlowErrorCode.KEY_BUSY: 409,
    FlowErrorCode.KEY_QUEUE_FULL: 409,
    FlowErrorCode.KEY_NOT_RELEASABLE: 409,
    FlowErrorCode.INVALID_DEFINITION: 400,
    FlowErrorCode.ALREADY_SUBMITTED: 409,
    FlowErrorCode.VERSION_CHANGED: 409,
    FlowErrorCode.NOT_SUBMITTED: 409,
    FlowErrorCode.SELF_APPROVAL: 403,
    FlowErrorCode.APPROVAL_REQUIRED: 409,
    FlowErrorCode.NOT_RESTORABLE: 409,
    FlowErrorCode.STEP_NOT_ALLOWED: 403,
}


def deny_all_authenticator(request: HttpRequest) -> Principal | None:
    """Default: refuse everyone, so the endpoints are closed until the host opts in."""
    return None


def default_scope_resolver(request: HttpRequest, principal: Principal) -> str:
    return "default"


def _error(exc: FlowEngineError) -> JsonResponse:
    body: dict[str, Any] = {"code": exc.code.value, "message": exc.message}
    if isinstance(exc, (InvalidInput, InvalidDefinition)):
        body["errors"] = exc.errors
    elif exc.field:
        body["field"] = exc.field
    response = JsonResponse({"error": body}, status=_STATUS[exc.code])
    if isinstance(exc, Overloaded):
        response["Retry-After"] = str(exc.retry_after)
    return response


def _body(request: HttpRequest) -> dict[str, Any]:
    try:
        data = json.loads(request.body or b"{}")
    except ValueError:
        raise InvalidInput([{"field": "body", "message": "Body must be JSON."}]) from None
    if not isinstance(data, dict):
        raise InvalidInput([{"field": "body", "message": "Body must be an object."}])
    return data


def _authenticate(request: HttpRequest) -> tuple[Principal, str] | JsonResponse:
    principal = conf.get_hook("AUTHENTICATOR")(request)
    if principal is None:
        return JsonResponse(
            {"error": {"code": FlowErrorCode.UNAUTHENTICATED.value, "message": "Unauthenticated."}},
            status=401,
        )
    return principal, conf.get_hook("SCOPE_RESOLVER")(request, principal)


def serialize_run(run: FlowRun) -> dict[str, Any]:
    definition = parse_definition(run.version.definition)
    hidden = {field.name for field in definition.input.fields if field.sensitive}
    return {
        "id": str(run.pk),
        "flow": run.flow.slug,
        "status": run.status,
        "outcome": run.outcome,
        "output": run.output,
        "input": {key: ("***" if key in hidden else value) for key, value in run.input.items()},
        "error_code": run.error_code,
        "error_category": run.error_category,
        "failed_step": run.failed_step,
        "cancel_requested": run.cancel_requested,
        "needs_attention": run.needs_attention,
        "key_state": run.key_state,
        "contract_major": run.version.contract_major,
        "parent_run_id": str(run.parent_run_id) if run.parent_run_id else None,
        "trace_id": run.trace_id,
        "request_ref": run.request_ref,
        "created_at": run.created_at.isoformat(),
        "finished_at": run.finished_at.isoformat() if run.finished_at else None,
    }


def serialize_record(record: FlowAudit) -> dict[str, Any]:
    """Steps, branches, signals and controls are as in ``semantics.trail``. Their times are
    milliseconds since ``started_at``. A step with ``checks`` is a decision."""
    return {
        "run_id": str(record.run_id),
        "flow": record.flow_slug,
        "status": record.status,
        "outcome": record.outcome,
        "error_code": record.error_code,
        "failed_step": record.failed_step,
        "needs_attention": record.needs_attention,
        "started_at": record.started_at.isoformat(),
        "finished_at": record.finished_at.isoformat(),
        "trace_id": record.trace_id.hex if record.trace_id else "",
        "started_by": {
            "trigger": record.trigger_kind,
            "kind": record.requested_by_kind,
            "id": record.requested_by_id,
            "parent_run_id": str(record.parent_run_id) if record.parent_run_id else None,
            "replay_of_id": str(record.replay_of_id) if record.replay_of_id else None,
        },
        "version": {
            "number": record.version_number,
            "hash": bytes(record.version_hash).hex(),
            "semantics_version": record.semantics_version,
        },
        **asdict(audit.read_trail(record)),
    }


def serialize_change(event: FlowChangeEvent) -> dict[str, Any]:
    return {
        "id": event.pk,
        "flow": event.flow_slug,
        "version": event.version_number,
        "action": event.action,
        "hash_before": event.hash_before,
        "hash_after": event.hash_after,
        "actor": {"kind": event.actor_kind, "id": event.actor_id},
        "reason": event.reason,
        "created_at": event.created_at.isoformat(),
    }


@csrf_exempt
@require_http_methods(["POST"])
def start_run(request: HttpRequest, slug: str) -> JsonResponse:
    auth = _authenticate(request)
    if isinstance(auth, JsonResponse):
        return auth
    principal, scope = auth
    try:
        data = _body(request)
        run = service.start_run(
            scope,
            slug,
            data.get("input") or {},
            principal=principal,
            mode=data.get("mode", "auto"),
            idempotency_key=request.headers.get("Idempotency-Key") or data.get("idempotency_key"),
            contract_major=data.get("contract_major"),
            trace_id=request.headers.get("X-Request-ID", ""),
            traceparent=request.headers.get("traceparent", ""),
        )
    except FlowEngineError as exc:
        return _error(exc)
    run = FlowRun.objects.select_related("flow", "version").get(pk=run.pk)
    return JsonResponse({"run": serialize_run(run)}, status=200 if run.finished_at else 202)


@require_http_methods(["GET"])
def get_run(request: HttpRequest, run_id: str) -> JsonResponse:
    auth = _authenticate(request)
    if isinstance(auth, JsonResponse):
        return auth
    principal, scope = auth
    try:
        run = service.get_run(scope, run_id, principal=principal)
    except FlowEngineError as exc:
        return _error(exc)
    return JsonResponse({"run": serialize_run(run)})


@require_http_methods(["GET"])
def get_run_trail(request: HttpRequest, run_id: UUID) -> JsonResponse:
    auth = _authenticate(request)
    if isinstance(auth, JsonResponse):
        return auth
    principal, scope = auth
    try:
        record = audit.get_record(scope, run_id, principal=principal)
    except FlowEngineError as exc:
        return _error(exc)
    return JsonResponse({"trail": serialize_record(record)})


@require_http_methods(["GET"])
def list_changes(request: HttpRequest) -> JsonResponse:
    """Newest first. ``before`` is the ``next_before`` of the previous page."""
    auth = _authenticate(request)
    if isinstance(auth, JsonResponse):
        return auth
    principal, scope = auth
    try:
        events = audit.list_changes(
            scope,
            principal=principal,
            flow_slug=request.GET.get("flow", ""),
            before=_event_id(request.GET.get("before")),
        )
    except FlowEngineError as exc:
        return _error(exc)
    is_full = len(events) == audit.CHANGE_LIST_LIMIT
    return JsonResponse(
        {
            "changes": [serialize_change(event) for event in events],
            "next_before": str(events[-1].pk) if is_full else None,
        }
    )


def _event_id(value: str | None) -> int | None:
    """A cursor that is wrong is refused. Starting again from the top would repeat events."""
    if not value:
        return None
    if not _EVENT_ID.fullmatch(value):
        raise InvalidInput([{"field": "before", "message": "Not a next_before of this list."}])
    return int(value)


@csrf_exempt
@require_http_methods(["POST"])
def send_signal(request: HttpRequest, run_id: str, name: str) -> JsonResponse:
    auth = _authenticate(request)
    if isinstance(auth, JsonResponse):
        return auth
    principal, scope = auth
    try:
        data = _body(request)
        service.send_signal(
            scope,
            run_id,
            name,
            data.get("payload") or {},
            principal=principal,
            dedupe_key=request.headers.get("Idempotency-Key") or data.get("dedupe_key"),
        )
    except FlowEngineError as exc:
        return _error(exc)
    return JsonResponse({"accepted": True}, status=202)


@csrf_exempt
@require_http_methods(["POST"])
def cancel_run(request: HttpRequest, run_id: str) -> JsonResponse:
    auth = _authenticate(request)
    if isinstance(auth, JsonResponse):
        return auth
    principal, scope = auth
    try:
        data = _body(request)
        run = service.cancel_run(
            scope, run_id, principal=principal, reason=str(data.get("reason") or "")
        )
    except FlowEngineError as exc:
        return _error(exc)
    run = FlowRun.objects.select_related("flow", "version").get(pk=run.pk)
    return JsonResponse({"run": serialize_run(run)}, status=202)


@csrf_exempt
@require_http_methods(["POST"])
def release_key(request: HttpRequest, run_id: UUID) -> JsonResponse:
    auth = _authenticate(request)
    if isinstance(auth, JsonResponse):
        return auth
    principal, scope = auth
    try:
        data = _body(request)
        run = service.release_key(
            scope, run_id, principal=principal, reason=str(data.get("reason") or "")
        )
    except FlowEngineError as exc:
        return _error(exc)
    return JsonResponse({"run": serialize_run(run)})
