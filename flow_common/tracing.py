"""Trace context: W3C ``traceparent`` in and out, and span ids that every pod can recompute.

A span id is derived from the run, branch, step, kind and attempt, so it is never stored: any
worker can rebuild the id it sent downstream, and old executions can still be matched to a
downstream log.
"""

import hashlib
import logging
import os
import re
import socket
import uuid
from datetime import datetime
from typing import Any

from . import conf

logger = logging.getLogger(__name__)

_TRACEPARENT = re.compile(r"^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$")
_ZERO_TRACE = "0" * 32
_ZERO_SPAN = "0" * 16
_HEX32 = re.compile(r"^[0-9a-f]{32}$")


def worker_id() -> str:
    """A short code for this process, to find which worker ran a step."""
    raw = f"{socket.gethostname()}:{os.getpid()}".encode()
    return hashlib.sha1(raw, usedforsecurity=False).hexdigest()[:16]


WORKER = worker_id()


def new_trace_id() -> str:
    return uuid.uuid4().hex


def parse_traceparent(header: str | None) -> tuple[str, str] | None:
    """Return ``(trace_id, parent_span_id)`` for a valid header, else ``None``."""
    match = _TRACEPARENT.match((header or "").strip().lower())
    if match is None:
        return None
    trace_id, span_id, _flags = match.groups()
    if trace_id == _ZERO_TRACE or span_id == _ZERO_SPAN:
        return None
    return trace_id, span_id


def is_trace_id(value: str) -> bool:
    return bool(_HEX32.match(value)) and value != _ZERO_TRACE


def span_id(run_pk: Any, branch_key: str, step_key: str, kind: str, attempt: int) -> str:
    """The 16-hex span id of one step attempt."""
    raw = f"{run_pk}|{branch_key}|{step_key}|{kind}|{attempt}".encode()
    digest = hashlib.sha256(raw).hexdigest()[:16]
    return _ZERO_SPAN[:-1] + "1" if digest == _ZERO_SPAN else digest


RUN_KIND = "RUN"


def run_span_id(run_pk: Any) -> str:
    """The span id of the whole run: the parent of its step spans."""
    return span_id(run_pk, "", "", RUN_KIND, 0)


def format_traceparent(trace_id: str, span: str) -> str:
    """A header value for an outbound call, or ``""`` when the run has no valid trace id."""
    if not is_trace_id(trace_id):
        return ""
    return f"00-{trace_id}-{span}-01"


def export_step(
    *,
    trace_id: str,
    span: str,
    parent_span: str,
    flow: str,
    version: int,
    step_key: str,
    kind: str,
    attempt: int,
    status: str,
    error_code: str,
    http_status: int | None,
    started_at: datetime | None,
    duration_ms: int,
) -> None:
    """Hand one finished attempt to the configured exporter. Never carries values and never
    raises: tracing must not fail a step."""
    exporter = conf.get_hook("TRACE_EXPORTER")
    if exporter is None or not is_trace_id(trace_id):
        return
    try:
        exporter(
            {
                "trace_id": trace_id,
                "span_id": span,
                "parent_span_id": parent_span,
                "flow": flow,
                "version": version,
                "step": step_key,
                "kind": kind,
                "attempt": attempt,
                "status": status,
                "error_code": error_code,
                "http_status": http_status,
                "started_at": started_at,
                "duration_ms": duration_ms,
            }
        )
    except Exception:  # noqa: BLE001 - an exporter bug must not fail the run
        logger.exception("Trace exporter failed")
