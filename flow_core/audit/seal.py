"""The sealed record of a finished run: which way it went and why (AD-7, AD-27, ADR 0041).
And the record of each change to a flow (ADR 0048).

They hold ids, names from the flow, codes, times and hashes. They never hold an input, a variable,
a payload, an answer or the text of an error."""

import heapq
import uuid
from collections.abc import Iterator
from dataclasses import replace
from datetime import datetime
from operator import itemgetter
from typing import Any

from flow_common import clock, conf, tracing
from flow_common.errors import FlowNotFound, PermissionDenied
from flow_common.principal import Principal

from ..domain.semantics import trail
from ..domain.semantics.trail import Branch, Control, Signal, Step, Trail, safe_code
from ..execution.receipts import possible_effects
from ..models import (
    WITHOUT_EFFECT_RECEIPT_STATES,
    BranchStatus,
    Flow,
    FlowAudit,
    FlowBranchRun,
    FlowChangeAction,
    FlowChangeEvent,
    FlowControlEvent,
    FlowRun,
    FlowSignal,
    FlowStepRun,
    FlowVersion,
    ReceiptState,
    StepKind,
    StepReceipt,
    StepStatus,
)

CHANGE_LIST_LIMIT = 50
FORKS = frozenset({"parallel", "for_each"})


def seal(run: FlowRun) -> None:
    """Write the record of ``run``, which has just been given its final values.

    Call it in the transaction that ends the run, with the run locked. An error must undo that
    transaction too: a run without a trail has not ended."""
    _write(run, _collect(run))


def seal_given(run: FlowRun, given: Trail) -> None:
    """Like ``seal``, with the steps and branches that ``given`` holds instead of the rows. What
    came from outside, signals and controls, is always read from the rows."""
    way = Trail(
        steps=tuple(replace(step, error_code=safe_code(step.error_code)) for step in given.steps),
        branches=tuple(
            replace(branch, error_code=safe_code(branch.error_code)) for branch in given.branches
        ),
        signals=_signals(run),
        controls=_controls(run),
    )
    _write(run, way)


def recorded(run: FlowRun) -> Trail:
    """The attempts and branches of a Postgres run as its rows have them now."""
    return Trail(
        steps=tuple(step for _, step in _steps(run)),
        branches=tuple(_branch(run, row) for row in _branch_rows(run)),
    )


def trail_of_receipts(run: FlowRun) -> Trail:
    """The steps that took effect or may have, and what was undone, as far as receipts tell. For a
    run whose runtime has lost everything else. Give it to ``seal_given``."""
    kept = (
        StepReceipt.objects.filter(run_id=run.pk)
        .exclude(state__in=WITHOUT_EFFECT_RECEIPT_STATES)
        .defer("saved")
    )
    return Trail(steps=tuple(_step_of(run, receipt) for receipt in kept.order_by("pk")))


def _write(run: FlowRun, way: Trail) -> None:
    FlowAudit.objects.create(
        run_id=run.pk,
        finished_at=run.finished_at,
        started_at=run.created_at,
        flow_id=run.flow_id,
        version_id=run.version_id,
        parent_run_id=run.parent_run_id,
        replay_of_id=run.replay_of_id,
        trace_id=uuid.UUID(run.trace_id) if tracing.is_trace_id(run.trace_id) else None,
        version_number=run.version.number,
        semantics_version=run.semantics_version,
        needs_attention=run.needs_attention,
        scope=run.scope,
        flow_slug=run.flow.slug,
        version_hash=bytes.fromhex(run.version.definition_hash),
        status=run.status,
        outcome=run.outcome,
        error_code=safe_code(run.error_code),
        failed_step=run.failed_step,
        trigger_kind=run.trigger_kind,
        requested_by_kind=run.requested_by_kind,
        requested_by_id=run.requested_by_id,
        trail=trail.encode(way),
    )


def record_change(
    flow: Flow,
    action: FlowChangeAction,
    *,
    principal: Principal,
    before: str,
    after: str,
    version: FlowVersion | None = None,
    reason: str = "",
) -> None:
    """Write down a change to ``flow``: the hash of what was changed, before and after.

    Call it in the transaction that makes the change. The flow must be locked since before the
    old state was read, or two changes at once would both start from the same hash."""
    FlowChangeEvent.objects.create(
        scope=flow.scope,
        flow_id=flow.pk,
        flow_slug=flow.slug,
        version_id=version.pk if version else None,
        version_number=version.number if version else None,
        action=action,
        hash_before=before,
        hash_after=after,
        actor_kind=principal.kind,
        actor_id=principal.id,
        reason=reason[:500],
        created_at=clock.now(),
    )


def get_record(scope: str, run_id: uuid.UUID, *, principal: Principal) -> FlowAudit:
    """The record of a finished run of the scope, for a caller who may read the audit.

    It asks for the permission first, so nobody else learns which runs exist. It does not look
    for the run: the record may outlive it. So an open and an unknown run get the same answer."""
    _require_permission(principal)
    record = FlowAudit.objects.filter(run_id=run_id, scope=scope).first()
    if record is None:
        raise FlowNotFound("No trail exists yet for a run with this id.")
    return record


def list_changes(
    scope: str, *, principal: Principal, flow_slug: str = "", before: int | None = None
) -> list[FlowChangeEvent]:
    """One page of the change history of the scope or of one flow, the newest first.

    ``before`` is the id of the last event of the page before. Ids never repeat, unlike times, and
    follow the order of the changes to a flow, because each of them locks the flow."""
    _require_permission(principal)
    events = FlowChangeEvent.objects.filter(scope=scope)
    if flow_slug:
        events = events.filter(flow_slug=flow_slug)
    if before is not None:
        events = events.filter(pk__lt=before)
    return list(events.order_by("-pk")[:CHANGE_LIST_LIMIT])


def read_trail(record: FlowAudit) -> Trail:
    return trail.decode(bytes(record.trail))


def _require_permission(principal: Principal) -> None:
    if not principal.has(conf.get("AUDIT_PERMISSION")):
        raise PermissionDenied("Permission denied.")


def _collect(run: FlowRun) -> Trail:
    """Branches, signals and receipts are only looked for in a run that can have them."""
    types = _step_types(run)
    branches = _branch_rows(run) if types & FORKS else []
    steps = _steps(run)
    if "request" in types and _may_miss_a_step(run, branches):
        steps = _with_unrecorded(run, steps)
    return Trail(
        steps=tuple(step for _, step in steps),
        branches=tuple(_branch(run, row) for row in branches),
        signals=_signals(run),
        controls=_controls(run),
    )


def _step_types(run: FlowRun) -> set[str]:
    return {step["type"] for step in run.version.definition["steps"].values()}


def _steps(run: FlowRun) -> list[tuple[datetime, Step]]:
    """Each step with the time at which it was recorded, in that order."""
    rows = FlowStepRun.objects.filter(run_id=run.pk).order_by("pk")
    return [
        (
            row["created_at"],
            Step(
                step=row["step_key"],
                status=row["status"],
                branch=row["branch_key"],
                kind=row["kind"],
                attempt=row["attempt"],
                at_ms=_since_start(run, row["started_at"] or row["created_at"]),
                duration_ms=row["duration_ms"],
                error_category=row["error_category"],
                error_code=safe_code(row["error_code"]),
                http_status=row["http_status"],
                retry_delay_ms=row["retry_delay_ms"],
                next_step=row["next_step_key"],
                case=row["case"],
                checks=row["checks"],
                build=row["build_id"],
            ),
        )
        for row in rows.values()
    ]


def _may_miss_a_step(run: FlowRun, branches: list[dict[str, Any]]) -> bool:
    """Whether a request may have been sent by a worker that did not record the step: it was
    lost, so another one took its run or branch over, or it still works on a branch."""
    return run.requeues > 0 or any(
        branch["requeues"] > 0 or branch["status"] == BranchStatus.RUNNING for branch in branches
    )


def _with_unrecorded(
    run: FlowRun, steps: list[tuple[datetime, Step]]
) -> Iterator[tuple[datetime, Step]]:
    """``steps``, and each request that only its receipt tells about, at the time it was sent.
    One that certainly had no effect is left out."""
    recorded = {
        (step.branch, step.step, step.attempt) for _, step in steps if step.kind == StepKind.FORWARD
    }
    unrecorded = [
        (receipt.created_at, _step_of(run, receipt))
        for receipt in possible_effects(run.pk).order_by("pk").defer("saved")
        if (receipt.branch_key, receipt.step_key, receipt.attempt) not in recorded
    ]
    return heapq.merge(steps, unrecorded, key=itemgetter(0))


def _step_of(run: FlowRun, receipt: StepReceipt) -> Step:
    """What a receipt tells about the attempt that it stands for."""
    is_done = receipt.state == ReceiptState.DONE
    return Step(
        step=receipt.step_key,
        status=StepStatus.SUCCEEDED if is_done else trail.UNKNOWN,
        branch=receipt.branch_key,
        kind=receipt.kind,
        attempt=receipt.attempt,
        at_ms=_since_start(run, receipt.created_at),
        build=receipt.build_id or conf.UNKNOWN_BUILD,
    )


def _branch_rows(run: FlowRun) -> list[dict[str, Any]]:
    rows = FlowBranchRun.objects.filter(run_id=run.pk).order_by(
        "step_key", "item_index", "branch_key"
    )
    return list(
        rows.values("step_key", "branch_key", "status", "error_code", "finished_at", "requeues")
    )


def _branch(run: FlowRun, row: dict[str, Any]) -> Branch:
    ended = row["finished_at"]
    return Branch(
        fork=row["step_key"],
        name=row["branch_key"],
        status=row["status"],
        error_code=safe_code(row["error_code"]),
        ended_ms=None if ended is None else _since_start(run, ended),
    )


def _signals(run: FlowRun) -> tuple[Signal, ...]:
    if "await_signal" not in _step_types(run):
        return ()
    rows = FlowSignal.objects.filter(run_id=run.pk).order_by("pk")
    return tuple(
        Signal(
            name=name,
            received_ms=_since_start(run, received),
            consumed_ms=None if consumed is None else _since_start(run, consumed),
        )
        for name, received, consumed in rows.values_list("name", "received_at", "consumed_at")
    )


def _controls(run: FlowRun) -> tuple[Control, ...]:
    rows = FlowControlEvent.objects.filter(run_id=run.pk).order_by("pk")
    return tuple(
        Control(
            action=row.action,
            at_ms=_since_start(run, row.created_at),
            actor_kind=row.actor_kind,
            actor_id=row.actor_id,
            reason=row.reason,
            status_before=row.status_before,
        )
        for row in rows
    )


def _since_start(run: FlowRun, at: datetime) -> int:
    return round((at - run.created_at).total_seconds() * 1000)
