"""JSON endpoints for building flows: catalog, validation, drafts, submission, publishing,
run history.

All of them need ``FLOW_AUTHOR_PERMISSION`` on the authenticated principal. For submission
``FLOW_COMPOSE_PERMISSION`` is enough. Those who approve need
``FLOW_APPROVE_PERMISSION`` to do so, and it lets them read a flow and its ``diff``. To
disable, enable or restore a flow takes ``FLOW_OPERATE_PERMISSION``.
"""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import Any
from uuid import UUID

from django.db.models import Q, QuerySet
from django.http import HttpRequest, JsonResponse
from django.views.decorators.csrf import csrf_exempt
from django.views.decorators.http import require_http_methods

from flow_common import conf, tracing
from flow_common.errors import (
    BreakingChangeError,
    FlowEngineError,
    FlowErrorCode,
    InvalidInput,
    PublishError,
)
from flow_common.principal import Principal
from flow_core.authoring import lifecycle
from flow_core.authoring.diff import Change
from flow_core.domain.schema.validate import check_definition
from flow_core.execution import service
from flow_core.execution.observe import observe
from flow_core.models import (
    OPEN_VERSION_STATUSES,
    Flow,
    FlowConnector,
    FlowControlEvent,
    FlowOutbox,
    FlowRun,
    FlowStepRun,
    FlowVersion,
    OutboxStatus,
)
from flow_integrations import outbox
from flow_integrations.registry import all_actions

from .views import _authenticate, _body, _error, serialize_run

RUN_LIST_LIMIT = 50
OUTBOX_LIST_LIMIT = 50


def _json_error(code: str, message: str, status: int, **extra: Any) -> JsonResponse:
    return JsonResponse({"error": {"code": code, "message": message, **extra}}, status=status)


def _authoring(
    view: Callable[..., JsonResponse], *, permissions: tuple[str, ...] = ("AUTHOR_PERMISSION",)
):
    """Authenticate, check that the principal has one of the permissions, which are names of
    settings, and pass ``(request, principal, scope)``."""

    def wrapper(request: HttpRequest, *args: Any, **kwargs: Any) -> JsonResponse:
        auth = _authenticate(request)
        if isinstance(auth, JsonResponse):
            return auth
        principal, scope = auth
        if not any(principal.has(conf.get(name)) for name in permissions):
            return _json_error(FlowErrorCode.FORBIDDEN.value, "Permission denied.", 403)
        return view(request, principal, scope, *args, **kwargs)

    wrapper.__name__ = view.__name__
    return wrapper


_reviewing = partial(
    _authoring, permissions=("COMPOSE_PERMISSION", "AUTHOR_PERMISSION", "APPROVE_PERMISSION")
)
_operating = partial(_authoring, permissions=("OPERATE_PERMISSION",))


def _get_flow(scope: str, slug: str) -> Flow | None:
    return Flow.objects.select_related("active_version").filter(scope=scope, slug=slug).first()


def _version_summary(version: FlowVersion) -> dict[str, Any]:
    return {
        "number": version.number,
        "status": version.status,
        "contract_major": version.contract_major,
        "requires_async": version.requires_async,
        "published_at": version.published_at.isoformat() if version.published_at else None,
        "definition_hash": version.definition_hash or None,
        "submitted_at": version.submitted_at.isoformat() if version.submitted_at else None,
        "submitted_by": {"kind": version.submitted_by_kind, "id": version.submitted_by_id}
        if version.submitted_at
        else None,
    }


def _flow_summary(flow: Flow) -> dict[str, Any]:
    active = flow.active_version
    return {
        "slug": flow.slug,
        "name": flow.name,
        "description": flow.description,
        "enabled": flow.enabled,
        "run_permission": flow.run_permission,
        "active_version": _version_summary(active) if active else None,
    }


def _problems(definition: dict[str, Any], scope: str) -> list[str]:
    _, errors = check_definition(definition, scope=scope)
    return errors


@require_http_methods(["GET"])
@_authoring
def catalog(request: HttpRequest, principal: Principal, scope: str) -> JsonResponse:
    actions = [
        {
            "name": spec.name,
            "permission": spec.permission,
            "idempotent": spec.idempotent,
            "errors": list(spec.errors),
            "timeout_seconds": spec.timeout_seconds,
            "input_schema": spec.input.model_json_schema(),
            "output_schema": spec.output.model_json_schema(),
        }
        for spec in sorted(all_actions().values(), key=lambda item: item.name)
    ]
    connectors = [
        {
            "name": connector.name,
            "base_url": connector.base_url,
            "allowed_methods": connector.allowed_methods,
            "allowed_path_prefixes": connector.allowed_path_prefixes,
            "auth_profiles": sorted(connector.auth_profiles),
            "require_auth": connector.require_auth,
        }
        for connector in FlowConnector.objects.filter(scope=scope, enabled=True).order_by("name")
    ]
    return JsonResponse(
        {
            "actions": actions,
            "connectors": connectors,
            "topics": sorted(conf.get("PUBLISH_TOPICS")),
        }
    )


@csrf_exempt
@require_http_methods(["POST"])
@_authoring
def validate(request: HttpRequest, principal: Principal, scope: str) -> JsonResponse:
    try:
        data = _body(request)
    except FlowEngineError as exc:
        return _error(exc)
    definition = data.get("definition")
    if not isinstance(definition, dict):
        return _json_error(FlowErrorCode.INVALID_INPUT.value, "definition must be an object.", 400)
    errors = _problems(definition, scope)
    return JsonResponse({"valid": not errors, "errors": errors})


@csrf_exempt
@require_http_methods(["GET", "POST"])
@_authoring
def flows(request: HttpRequest, principal: Principal, scope: str) -> JsonResponse:
    if request.method == "GET":
        queryset = (
            Flow.objects.filter(scope=scope).select_related("active_version").order_by("slug")
        )
        return JsonResponse({"flows": [_flow_summary(flow) for flow in queryset]})
    try:
        data = _body(request)
    except FlowEngineError as exc:
        return _error(exc)
    slug = str(data.get("slug") or "").strip()
    if not slug or not slug.replace("-", "").replace("_", "").isalnum():
        return _json_error(
            FlowErrorCode.INVALID_INPUT.value, "slug must be letters, digits, - or _.", 400
        )
    if Flow.objects.filter(scope=scope, slug=slug).exists():
        return _json_error(
            FlowErrorCode.IDEMPOTENCY_CONFLICT.value, "A flow with this slug exists.", 409
        )
    flow = service.create_flow(
        scope,
        slug,
        name=str(data.get("name") or ""),
        description=str(data.get("description") or ""),
        run_permission=str(data.get("run_permission") or ""),
        principal=principal,
    )
    return JsonResponse({"flow": _flow_summary(flow)}, status=201)


@require_http_methods(["GET"])
@partial(_authoring, permissions=("AUTHOR_PERMISSION", "APPROVE_PERMISSION"))
def flow_detail(request: HttpRequest, principal: Principal, scope: str, slug: str) -> JsonResponse:
    flow = _get_flow(scope, slug)
    if flow is None:
        return _json_error(FlowErrorCode.NOT_FOUND.value, "Flow not found.", 404)
    versions = list(flow.versions.order_by("-number"))
    draft = next((item for item in versions if item.status in OPEN_VERSION_STATUSES), None)
    active = flow.active_version
    return JsonResponse(
        {
            "flow": _flow_summary(flow),
            "versions": [_version_summary(item) for item in versions],
            "draft": {"definition": draft.definition, "layout": draft.layout} if draft else None,
            "active": {"definition": active.definition, "layout": active.layout}
            if active
            else None,
        }
    )


@csrf_exempt
@require_http_methods(["PUT"])
@_authoring
def save_draft(request: HttpRequest, principal: Principal, scope: str, slug: str) -> JsonResponse:
    flow = _get_flow(scope, slug)
    if flow is None:
        return _json_error(FlowErrorCode.NOT_FOUND.value, "Flow not found.", 404)
    try:
        data = _body(request)
    except FlowEngineError as exc:
        return _error(exc)
    definition = data.get("definition")
    if not isinstance(definition, dict):
        return _json_error(FlowErrorCode.INVALID_INPUT.value, "definition must be an object.", 400)
    layout = data.get("layout") if isinstance(data.get("layout"), dict) else {}
    draft = service.save_draft(flow, definition, layout, principal=principal)
    return JsonResponse(
        {"version": _version_summary(draft), "errors": _problems(definition, scope)}
    )


@csrf_exempt
@require_http_methods(["POST"])
@partial(_authoring, permissions=("COMPOSE_PERMISSION", "AUTHOR_PERMISSION"))
def submit(request: HttpRequest, principal: Principal, scope: str, slug: str) -> JsonResponse:
    flow = _get_flow(scope, slug)
    if flow is None:
        return _json_error(FlowErrorCode.NOT_FOUND.value, "Flow not found.", 404)
    try:
        version = lifecycle.submit(flow, principal=principal)
    except FlowEngineError as exc:
        return _error(exc)
    editors = [{"kind": editor.kind, "id": editor.id} for editor in lifecycle.editors(version)]
    return JsonResponse({"version": _version_summary(version), "editors": editors})


def _serialize_difference(change: Change) -> dict[str, Any]:
    return {
        "area": change.area,
        "change": change.kind,
        "path": change.path,
        "before": change.before,
        "after": change.after,
    }


@require_http_methods(["GET"])
@_reviewing
def diff(request: HttpRequest, principal: Principal, scope: str, slug: str) -> JsonResponse:
    """What the newest draft changes in the live version. ``live`` is null if there is none."""
    flow = _get_flow(scope, slug)
    if flow is None:
        return _json_error(FlowErrorCode.NOT_FOUND.value, "Flow not found.", 404)
    try:
        found = lifecycle.compare_with_live(flow)
    except FlowEngineError as exc:
        return _error(exc)
    return JsonResponse(
        {
            "draft": _version_summary(found.draft),
            "live": _version_summary(found.live) if found.live else None,
            "changes": [_serialize_difference(change) for change in found.changes],
        }
    )


@csrf_exempt
@require_http_methods(["POST"])
@_authoring
def publish(request: HttpRequest, principal: Principal, scope: str, slug: str) -> JsonResponse:
    flow = _get_flow(scope, slug)
    if flow is None:
        return _json_error(FlowErrorCode.NOT_FOUND.value, "Flow not found.", 404)
    try:
        data = _body(request)
    except FlowEngineError as exc:
        return _error(exc)
    draft = lifecycle.newest_open(flow)
    if draft is None:
        return _json_error(FlowErrorCode.NOT_FOUND.value, "There is no draft to publish.", 404)
    try:
        version = service.publish_version(
            draft,
            acknowledge_breaking=bool(data.get("acknowledge_breaking")),
            principal=principal,
        )
    except (FlowEngineError, PublishError, BreakingChangeError) as exc:
        return _not_published(exc)
    return JsonResponse({"version": _version_summary(version)})


def _not_published(exc: FlowEngineError | PublishError | BreakingChangeError) -> JsonResponse:
    if isinstance(exc, PublishError):
        return _json_error(
            "PUBLISH_INVALID", "The definition is not valid.", 422, errors=exc.errors
        )
    if isinstance(exc, BreakingChangeError):
        return _json_error(
            "BREAKING_CHANGE",
            "The change breaks the current contract.",
            409,
            changes=[str(change) for change in exc.changes],
        )
    return _error(exc)


@csrf_exempt
@require_http_methods(["POST"])
@partial(_authoring, permissions=("APPROVE_PERMISSION",))
def approve(request: HttpRequest, principal: Principal, scope: str, slug: str) -> JsonResponse:
    flow = _get_flow(scope, slug)
    if flow is None:
        return _json_error(FlowErrorCode.NOT_FOUND.value, "Flow not found.", 404)
    try:
        data = _body(request)
        version = lifecycle.approve(
            flow,
            str(data.get("definition_hash") or ""),
            principal=principal,
            acknowledge_breaking=data.get("acknowledge_breaking") is True,
        )
    except (FlowEngineError, PublishError, BreakingChangeError) as exc:
        return _not_published(exc)
    return JsonResponse({"version": _version_summary(version)})


@csrf_exempt
@require_http_methods(["POST"])
@partial(_authoring, permissions=("APPROVE_PERMISSION",))
def reject(request: HttpRequest, principal: Principal, scope: str, slug: str) -> JsonResponse:
    flow = _get_flow(scope, slug)
    if flow is None:
        return _json_error(FlowErrorCode.NOT_FOUND.value, "Flow not found.", 404)
    try:
        data = _body(request)
        version = lifecycle.reject(flow, data.get("reason"), principal=principal)
    except FlowEngineError as exc:
        return _error(exc)
    return JsonResponse({"version": _version_summary(version)})


@csrf_exempt
@require_http_methods(["POST"])
@_operating
def disable(request: HttpRequest, principal: Principal, scope: str, slug: str) -> JsonResponse:
    return _set_enabled(request, principal, scope, slug, False)


@csrf_exempt
@require_http_methods(["POST"])
@_operating
def enable(request: HttpRequest, principal: Principal, scope: str, slug: str) -> JsonResponse:
    return _set_enabled(request, principal, scope, slug, True)


def _set_enabled(
    request: HttpRequest, principal: Principal, scope: str, slug: str, enabled: bool
) -> JsonResponse:
    flow = _get_flow(scope, slug)
    if flow is None:
        return _json_error(FlowErrorCode.NOT_FOUND.value, "Flow not found.", 404)
    try:
        reason = _body(request).get("reason")
        lifecycle.require_operator(principal, reason)
    except FlowEngineError as exc:
        return _error(exc)
    changed = service.set_enabled(flow, enabled, principal=principal, reason=reason)
    return JsonResponse({"flow": _flow_summary(changed)})


@csrf_exempt
@require_http_methods(["POST"])
@_operating
def restore(request: HttpRequest, principal: Principal, scope: str, slug: str) -> JsonResponse:
    flow = _get_flow(scope, slug)
    if flow is None:
        return _json_error(FlowErrorCode.NOT_FOUND.value, "Flow not found.", 404)
    try:
        data = _body(request)
        version = lifecycle.restore(
            flow,
            _version_number(data.get("version")),
            data.get("reason"),
            principal=principal,
            acknowledge_breaking=data.get("acknowledge_breaking") is True,
        )
    except (FlowEngineError, PublishError, BreakingChangeError) as exc:
        return _not_published(exc)
    return JsonResponse({"version": _version_summary(version)})


def _version_number(value: Any) -> int:
    """``True`` is an ``int`` in Python, and would be version 1."""
    if type(value) is not int:
        raise InvalidInput(
            [{"field": "version", "message": "This must be the number of a version."}]
        )
    return value


def _parse_before(value: str | None) -> tuple[datetime, str] | None:
    """Parse a ``next_before`` cursor: ``<created_at>,<run id>``."""
    if not value or "," not in value:
        return None
    stamp, _, run_id = value.rpartition(",")
    try:
        parsed = datetime.fromisoformat(stamp.replace(" ", "+"))
        UUID(run_id)
    except ValueError:
        return None
    return (parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)), run_id


def _list_runs(scope: str) -> QuerySet[FlowRun]:
    """Runs of a scope for a list view: the wide columns are not loaded."""
    return (
        FlowRun.objects.filter(scope=scope)
        .select_related("flow", "version")
        .defer("vars", "principal_permissions", "version__layout", "version__manifest")
    )


@require_http_methods(["GET"])
@_authoring
def runs(request: HttpRequest, principal: Principal, scope: str) -> JsonResponse:
    """Newest first. ``before`` (the ``next_before`` of the previous page) is a keyset cursor."""
    queryset = _list_runs(scope)
    slug = request.GET.get("flow")
    if slug:
        queryset = queryset.filter(flow__slug=slug)
    before = _parse_before(request.GET.get("before"))
    if before is not None:
        stamp, run_id = before
        queryset = queryset.filter(Q(created_at__lt=stamp) | Q(created_at=stamp, pk__lt=run_id))
    items = list(queryset.order_by("-created_at", "-pk")[:RUN_LIST_LIMIT])
    next_before = (
        f"{items[-1].created_at.isoformat()},{items[-1].pk}"
        if len(items) == RUN_LIST_LIMIT
        else None
    )
    return JsonResponse({"runs": [serialize_run(run) for run in items], "next_before": next_before})


def _steps(run: FlowRun) -> list[dict[str, Any]]:
    """From the step rows of a Postgres run. A run on a runtime of its own has none: its steps
    come from the runtime while it is open and from its trail once it has ended (ADR 0043)."""
    if run.runtime == conf.POSTGRES_RUNTIME:
        return [_serialize_step(run, row) for row in run.steps.all()]
    return [
        {
            "step": each.step,
            "branch": each.branch,
            "kind": each.kind,
            "attempt": each.attempt,
            "status": each.status,
            "error_code": each.error_code,
            "http_status": each.http_status,
            "duration_ms": each.duration_ms,
            "retry_delay_ms": each.retry_delay_ms,
            "next": each.next_step,
            "started_at": (run.created_at + timedelta(milliseconds=each.at_ms)).isoformat(),
            "claimed_by": "",
            "span_id": tracing.span_id(run.pk, each.branch, each.step, each.kind, each.attempt),
        }
        for each in observe(run).trail.steps
    ]


def _serialize_step(run: FlowRun, row: FlowStepRun) -> dict[str, Any]:
    return {
        "step": row.step_key,
        "branch": row.branch_key,
        "kind": row.kind,
        "attempt": row.attempt,
        "status": row.status,
        "error_code": row.error_code,
        "http_status": row.http_status,
        "duration_ms": row.duration_ms,
        "retry_delay_ms": row.retry_delay_ms,
        "next": row.next_step_key,
        "started_at": row.started_at.isoformat() if row.started_at else None,
        "claimed_by": row.claimed_by,
        "span_id": tracing.span_id(run.pk, row.branch_key, row.step_key, row.kind, row.attempt),
    }


@require_http_methods(["GET"])
@_authoring
def run_steps(request: HttpRequest, principal: Principal, scope: str, run_id: str) -> JsonResponse:
    run = FlowRun.objects.select_related("flow", "version").filter(pk=run_id, scope=scope).first()
    if run is None:
        return _json_error(FlowErrorCode.NOT_FOUND.value, "Run not found.", 404)
    return JsonResponse({"run": serialize_run(run), "steps": _steps(run)})


@require_http_methods(["GET"])
@_authoring
def run_trace(request: HttpRequest, principal: Principal, scope: str, run_id: str) -> JsonResponse:
    """One run, its steps, the signals it received and the runs it started, in one answer."""
    run = FlowRun.objects.select_related("flow", "version").filter(pk=run_id, scope=scope).first()
    if run is None:
        return _json_error(FlowErrorCode.NOT_FOUND.value, "Run not found.", 404)
    children = list(
        FlowRun.objects.filter(scope=scope)
        .filter(Q(parent_run=run) | Q(replay_of=run))
        .select_related("flow", "version")
        .order_by("created_at")
    )
    signals = [
        {
            "name": signal.name,
            "sender_kind": signal.sender_kind,
            "sender_id": signal.sender_id,
            "received_at": signal.received_at.isoformat(),
            "consumed_at": signal.consumed_at.isoformat() if signal.consumed_at else None,
        }
        for signal in run.signals.order_by("pk")
    ]
    control_events = [
        {
            "action": event.action,
            "actor_kind": event.actor_kind,
            "actor_id": event.actor_id,
            "reason": event.reason,
            "status_before": event.status_before,
            "created_at": event.created_at.isoformat(),
        }
        for event in FlowControlEvent.objects.filter(run_id=run.pk).order_by("pk")
    ]
    return JsonResponse(
        {
            "run": serialize_run(run),
            "control_events": control_events,
            "outbox": [_serialize_outbox(row) for row in run.outbox.order_by("pk")],
            "traceparent": tracing.format_traceparent(run.trace_id, run.parent_span_id or "0" * 16),
            "parent_span_id": run.parent_span_id,
            "steps": _steps(run),
            "signals": signals,
            "children": [
                {
                    "run": serialize_run(child),
                    "relation": "detached" if child.parent_run_id == run.pk else "replay",
                    "steps": _steps(child),
                }
                for child in children
            ],
        }
    )


@require_http_methods(["GET"])
@_authoring
def trace_runs(
    request: HttpRequest, principal: Principal, scope: str, trace_id: str
) -> JsonResponse:
    """Every run that shares one trace, across flows, oldest first."""
    if not tracing.is_trace_id(trace_id):
        return _json_error(FlowErrorCode.NOT_FOUND.value, "Trace not found.", 404)
    items = list(_list_runs(scope).filter(trace_id=trace_id).order_by("created_at")[:200])
    return JsonResponse({"trace_id": trace_id, "runs": [serialize_run(run) for run in items]})


def _serialize_outbox(row: FlowOutbox) -> dict[str, Any]:
    return {
        "id": str(row.pk),
        "run_id": str(row.run_id),
        "step": row.step_key,
        "branch": row.branch_key,
        "topic": row.topic,
        "key": row.key,
        "status": row.status,
        "attempts": row.attempts,
        "last_error": row.last_error,
        "next_attempt_at": row.next_attempt_at.isoformat(),
        "created_at": row.created_at.isoformat(),
        "sent_at": row.sent_at.isoformat() if row.sent_at else None,
    }


@require_http_methods(["GET"])
@_authoring
def outbox_messages(request: HttpRequest, principal: Principal, scope: str) -> JsonResponse:
    """Queued publish messages for this scope. Default status is DEAD (the operator inbox)."""
    status = request.GET.get("status") or OutboxStatus.DEAD
    if status not in OutboxStatus.values:
        return _json_error(FlowErrorCode.INVALID_INPUT.value, "Unknown outbox status.", 400)
    items = list(
        FlowOutbox.objects.filter(scope=scope, status=status).order_by("-created_at", "-pk")[
            :OUTBOX_LIST_LIMIT
        ]
    )
    return JsonResponse({"messages": [_serialize_outbox(row) for row in items]})


@csrf_exempt
@require_http_methods(["POST"])
@_authoring
def requeue_outbox(
    request: HttpRequest, principal: Principal, scope: str, message_id: UUID
) -> JsonResponse:
    """Give a dead message another round of attempts. The next sweeper pass will claim it."""
    row = FlowOutbox.objects.filter(pk=message_id, scope=scope).first()
    if row is None:
        return _json_error(FlowErrorCode.NOT_FOUND.value, "Message not found.", 404)
    if row.status != OutboxStatus.DEAD:
        return _json_error(
            FlowErrorCode.INVALID_INPUT.value, "Only dead messages can be requeued.", 400
        )
    outbox.requeue_dead([row.pk])
    row.refresh_from_db()
    return JsonResponse({"message": _serialize_outbox(row)})
