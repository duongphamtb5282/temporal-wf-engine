"""The one place where a run ends."""

from collections.abc import Callable
from typing import Any

from django.db import transaction

from flow_common import clock, conf, events, tracing
from flow_common.errors import RUNTIME_LOST, ErrorCategory, Failure

from ..audit import seal as audit
from ..domain.semantics.trail import Trail
from ..models import TERMINAL_RUN_STATUSES, FlowRun, RunStatus
from . import concurrency
from .transactions import in_transaction


class StaleClaim(Exception):
    """This worker no longer owns the run or branch."""


def end_run(
    run: FlowRun,
    epoch: int,
    status: str,
    *,
    trail: Trail | None = None,
    export_steps: Callable[[], None] | None = None,
    **fields: Any,
) -> None:
    """End ``run`` with ``status``, seal its trail and tell the host once, after the commit.

    If the trail cannot be written, the run does not end either. A runtime without rows for steps
    and branches hands them over in ``trail``, and exports their spans in ``export_steps``.

    ``epoch`` is the claim under which the caller works. If another worker has the run by now,
    or the run has ended, this raises ``StaleClaim`` and the caller's transaction, if there is
    one, is rolled back: whatever else it did was not its to do either."""
    now = clock.now()
    fields = {**fields, "status": status, "resume_at": None, "heartbeat_at": now}
    fields["finished_at"] = now
    with in_transaction():
        owned = FlowRun.objects.filter(pk=run.pk, claim_epoch=epoch)
        if not owned.exclude(status__in=TERMINAL_RUN_STATUSES).select_for_update().exists():
            raise StaleClaim(str(run.pk))
        owned.update(**fields)
        for name, value in fields.items():
            setattr(run, name, value)
        if trail is None:
            audit.seal(run)
        else:
            audit.seal_given(run, trail)
        concurrency.leave(run)
        announce(run, export_steps)


def announce(run: FlowRun, export_steps: Callable[[], None] | None = None) -> None:
    """Tell the host after the commit that ``run`` has ended, and export the span of the run.
    Both may hear of one run more than once. The spans of the steps leave after the event and
    before the span of the run."""
    failed_undo = run.status == RunStatus.COMPENSATION_FAILED
    events.emit(events.RUN_COMPENSATION_FAILED if failed_undo else events.RUN_COMPLETED, run.pk)
    if export_steps is not None:
        export_steps()
    _export_span(run)


def end_waiting_run(run: FlowRun, failure: Failure, **fields: Any) -> None:
    """End a run that waits for its key. It has done nothing, so there is nothing to undo. Call
    with the key locked, so that the run cannot get it meanwhile."""
    end_run(
        run,
        run.claim_epoch,
        RunStatus.FAILED,
        error_code=failure.code,
        error_category=failure.category.value,
        **fields,
    )


def end_lost_run(run: FlowRun, *, trail: Trail) -> None:
    """End a run that its runtime does not know any more.

    A run that was being undone ends ``COMPENSATION_FAILED``: some of it is undone and some is not,
    which ``FAILED`` would hide, and hosts wait for the event that comes with it."""
    undoing = run.status == RunStatus.COMPENSATING
    end_run(
        run,
        run.claim_epoch,
        RunStatus.COMPENSATION_FAILED if undoing else RunStatus.FAILED,
        trail=trail,
        error_code=RUNTIME_LOST,
        error_category=ErrorCategory.INTERNAL.value,
        needs_attention=True,
    )


def _export_span(run: FlowRun) -> None:
    """Export the span that covers the whole run."""
    if conf.get_hook("TRACE_EXPORTER") is None:
        return
    transaction.on_commit(
        lambda: tracing.export_step(
            trace_id=run.trace_id,
            span=tracing.run_span_id(run.pk),
            parent_span=run.parent_span_id,
            flow=run.flow.slug,
            version=run.version.number,
            step_key="",
            kind=tracing.RUN_KIND,
            attempt=0,
            status=run.status,
            error_code=run.error_code,
            http_status=None,
            started_at=run.created_at,
            duration_ms=int((run.finished_at - run.created_at).total_seconds() * 1000),
        )
    )
