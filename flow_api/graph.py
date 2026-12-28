"""``runs/<id>/graph/``: where a run is on its flow (TMP-10, ADR 0043)."""

import hashlib
import json
from datetime import datetime, timedelta
from functools import partial
from typing import Any
from uuid import UUID

from django.http import HttpRequest, HttpResponse, HttpResponseNotModified, JsonResponse
from django.views.decorators.http import require_http_methods

from flow_common.errors import FlowErrorCode
from flow_common.principal import Principal
from flow_core.audit import seal as audit
from flow_core.domain.schema.definition import ForEachStep, ParallelStep, parse_definition
from flow_core.domain.semantics.trail import Trail
from flow_core.execution import graph
from flow_core.execution.observe import observe
from flow_core.models import TERMINAL_RUN_STATUSES, FlowAudit, FlowRun, FlowVersion

from .authoring import _authoring, _json_error

ITEMS_PER_PAGE = 50
_READERS = ("AUTHOR_PERMISSION", "OPERATE_PERMISSION")
# A run that one of these ended was stopped where it stood.
_INTERRUPTIONS = ("RUN_CANCELLED", "RUN_DEADLINE_EXCEEDED")


def _found(scope: str, run_id: UUID) -> tuple[dict[str, Any], FlowVersion, Trail, tuple] | None:
    """The run, the version it is pinned to and how far it has come. The row of a run is removed
    after a while, its record stays for the audit period."""
    run = FlowRun.objects.select_related("flow", "version").filter(pk=run_id, scope=scope).first()
    if run is not None:
        seen = observe(run)
        head = _head(run.pk, run.flow.slug, run.version.number, run.status, run.created_at)
        head |= {"runtime": run.runtime, "live": seen.live, "finished_at": _text(run.finished_at)}
        head["error"] = run.error_code or None
        return head, run.version, seen.trail, seen.open
    record = FlowAudit.objects.filter(run_id=run_id, scope=scope).first()
    if record is None:
        return None
    version = FlowVersion.objects.get(pk=record.version_id)
    head = _head(run_id, record.flow_slug, record.version_number, record.status, record.started_at)
    head |= {"runtime": None, "live": True, "finished_at": _text(record.finished_at)}
    head["error"] = record.error_code or None
    return head, version, audit.read_trail(record), ()


def _head(run_id: UUID, flow: str, version: int, status: str, started: datetime) -> dict[str, Any]:
    return {
        "id": str(run_id),
        "flow": flow,
        "version": version,
        "status": status,
        "started_at": _text(started),
    }


def _text(at: datetime | None) -> str | None:
    return at.isoformat() if at else None


def _not_found() -> JsonResponse:
    return _json_error(FlowErrorCode.NOT_FOUND.value, "Run not found.", 404)


@require_http_methods(["GET"])
@partial(_authoring, permissions=_READERS)
def run_graph(request: HttpRequest, principal: Principal, scope: str, run_id: UUID) -> HttpResponse:
    found = _found(scope, run_id)
    if found is None:
        return _not_found()
    head, version, way, open_steps = found
    definition = parse_definition(version.definition)
    built = graph.build(
        definition,
        way,
        open_steps,
        terminal=head["status"] in TERMINAL_RUN_STATUSES,
        interrupted=head["error"] in _INTERRUPTIONS,
    )
    started = datetime.fromisoformat(head["started_at"])
    for node in built["nodes"]:
        at_ms = node.pop("at_ms")
        node["started_at"] = (
            None if at_ms is None else _text(started + timedelta(milliseconds=at_ms))
        )
    body = {"run": head, "start": definition.start, **built}
    digest = hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()
    etag = f'"{digest[:32]}"'
    unchanged = request.headers.get("If-None-Match") == etag
    response = HttpResponseNotModified() if unchanged else JsonResponse(body)
    response["ETag"] = etag
    response["Cache-Control"] = "private, no-cache"
    return response


@require_http_methods(["GET"])
@partial(_authoring, permissions=_READERS)
def run_graph_items(
    request: HttpRequest, principal: Principal, scope: str, run_id: UUID, step: str
) -> HttpResponse:
    """The items of a ``for_each``, or the branches of a ``parallel``. ``cursor`` is the
    ``next_cursor`` of the page before."""
    found = _found(scope, run_id)
    if found is None:
        return _not_found()
    _, version, way, _ = found
    fork = parse_definition(version.definition).steps.get(step)
    if not isinstance(fork, (ForEachStep, ParallelStep)):
        return _json_error(FlowErrorCode.NOT_FOUND.value, "The step has no items.", 404)
    cursor = request.GET.get("cursor", "0")
    start = int(cursor) if cursor.isdigit() else 0
    every = graph.items(way, step)
    page = every[start : start + ITEMS_PER_PAGE]
    end = start + len(page)
    return JsonResponse(
        {
            "items": [
                {
                    "name": each.name,
                    "status": each.status,
                    "error_code": each.error_code,
                    "ended_ms": each.ended_ms,
                }
                for each in page
            ],
            "next_cursor": str(end) if end < len(every) else None,
        }
    )
