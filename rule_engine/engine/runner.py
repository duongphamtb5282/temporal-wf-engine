"""Step execution. One worker claims a run or branch, executes steps, and writes each step in
one atomic transaction fenced by ``claim_epoch``. A worker that lost its claim cannot write.

Nothing here sleeps. A wait is a row with ``resume_at``; the scheduler wakes it later.
"""

import logging
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from django.db import IntegrityError, transaction
from django.db.models import Case, CharField, F, IntegerField, Q, Value, When
from pydantic import BaseModel, ValidationError

from .. import clock, conf, registry, tracing
from ..dispatch import schedule
from ..errors import ACTION_CRASHED, ActionError, ErrorCategory, Failure
from ..http.request_step import RequestResult, execute_request
from ..http.retry import Outcome, RetryDecision, decide_retry, decide_undo_retry, resume_time
from ..models import (
    BranchStatus,
    FlowBranchRun,
    FlowOutbox,
    FlowRun,
    FlowSignal,
    FlowStepRun,
    JoinState,
    ReceiptState,
    RunStatus,
    StepKind,
    StepStatus,
)
from ..principal import Principal
from ..registry import ActionContext
from ..schema.definition import (
    ActionStep,
    AwaitSignalStep,
    BranchEndStep,
    ComputeStep,
    DecisionStep,
    DelayStep,
    EndStep,
    FlowDefinition,
    ForEachStep,
    ParallelStep,
    PublishStep,
    RequestStep,
    has_default_retry,
    parse_definition,
)
from ..semantics import effects, forks, steps, versions
from ..semantics.paths import (
    MISSING,
    ReferenceMissing,
    is_ref,
    resolve_path,
    resolve_structure,
)
from . import confirm, fanout, finalize, no_return, receipts, undo
from .finalize import StaleClaim
from .transactions import in_transaction

logger = logging.getLogger(__name__)

OUTCOME_UNKNOWN = "REQUEST_OUTCOME_UNKNOWN"
# An undo does not end with the deadline of the run. The timeout of the request limits it.
UNDO_SECONDS = 3600.0


RUN_CANCELLED = Failure("RUN_CANCELLED", ErrorCategory.CONFLICT)


class SaveFailed(Exception):
    """The result of an action has no such field. Raised inside its savepoint to roll it back."""

    def __init__(self, failure: Failure):
        super().__init__(failure.code)
        self.failure = failure


class ActionTimeout(Exception):
    """An action ran longer than it declared. Raised inside its savepoint to roll it back."""


@dataclass
class Cursor:
    run: FlowRun
    branch: FlowBranchRun | None
    defn: FlowDefinition
    step_key: str
    attempt: int
    vars: dict[str, Any]
    epoch: int
    principal: Principal
    started: float = field(default_factory=time.monotonic)
    step_started: datetime | None = None
    # The build that does the work of this attempt: this worker's, unless a lost one did it.
    step_build: str = ""
    pending: list[dict[str, Any]] = field(default_factory=list)

    @property
    def branch_key(self) -> str:
        if self.branch is None:
            return ""
        return f"{self.branch.step_key}:{self.branch.branch_key}"

    @property
    def row(self):
        return self.branch if self.branch is not None else self.run

    def context(self) -> dict[str, Any]:
        return {"input": self.run.input, "vars": self.vars}

    def seconds_remaining(self) -> float:
        return max((self.run.deadline_at - clock.now()).total_seconds(), 0.0)

    def idempotency_key(self, suffix: str = "") -> str:
        parts = [str(self.run.pk), self.branch_key, self.step_key]
        if suffix:
            parts.append(suffix)
        return ":".join(parts)

    def span_id(self) -> str:
        return tracing.span_id(
            self.run.pk, self.branch_key, self.step_key, StepKind.FORWARD, self.attempt
        )

    def over_budget(self) -> bool:
        return time.monotonic() - self.started > conf.get("TASK_TIME_BUDGET_SECONDS")


# ----------------------------------------------------------------------------- writes


def _flush_pending(cursor: Cursor) -> None:
    """Write the steps that were run in memory (commit fusion) and move the cursor row to the
    step the cursor is at now. Called before any other write, so rows keep their order."""
    if not cursor.pending:
        return
    rows, cursor.pending = cursor.pending, []
    model = type(cursor.row)
    with in_transaction():
        try:
            FlowStepRun.objects.bulk_create([FlowStepRun(run=cursor.run, **row) for row in rows])
        except IntegrityError as exc:
            raise StaleClaim("duplicate step row") from exc
        updated = model.objects.filter(pk=cursor.row.pk, claim_epoch=cursor.epoch).update(
            current_step=cursor.step_key,
            step_attempt=1,
            vars=cursor.vars,
            heartbeat_at=clock.now(),
        )
        if updated != 1:
            raise StaleClaim(str(cursor.row.pk))
    cursor.row.current_step = cursor.step_key
    cursor.row.step_attempt = 1
    cursor.row.vars = cursor.vars
    for row in rows:
        _export_span(cursor, row)


def _export_span(cursor: Cursor, row: dict[str, Any]) -> None:
    if conf.get_hook("TRACE_EXPORTER") is None:
        return
    run = cursor.run
    transaction.on_commit(
        lambda: tracing.export_step(
            trace_id=run.trace_id,
            span=tracing.span_id(
                run.pk, row["branch_key"], row["step_key"], row["kind"], row["attempt"]
            ),
            parent_span=tracing.run_span_id(run.pk),
            flow=run.flow.slug,
            version=run.version.number,
            step_key=row["step_key"],
            kind=row["kind"],
            attempt=row["attempt"],
            status=row["status"],
            error_code=row["error_code"],
            http_status=row["http_status"],
            started_at=row["started_at"],
            duration_ms=row["duration_ms"],
        )
    )


def _fenced(cursor: Cursor, **fields: Any) -> None:
    _flush_pending(cursor)
    fields.setdefault("heartbeat_at", clock.now())
    model = type(cursor.row)
    updated = model.objects.filter(pk=cursor.row.pk, claim_epoch=cursor.epoch).update(**fields)
    if updated != 1:
        raise StaleClaim(str(cursor.row.pk))
    for key, value in fields.items():
        setattr(cursor.row, key, value)


def _assert_fenced(cursor: Cursor) -> None:
    """Runs lock their row so a stale worker cannot act. Branch rows are not locked here: a
    branch that later ends takes the run lock first, and locking the branch row would invert
    that order."""
    model = type(cursor.row)
    queryset = model.objects.filter(pk=cursor.row.pk, claim_epoch=cursor.epoch)
    if cursor.branch is None:
        queryset = queryset.select_for_update()
    if not queryset.exists():
        raise StaleClaim(str(cursor.row.pk))


@contextmanager
def _claimed(cursor: Cursor) -> Iterator[None]:
    """One transaction in which this worker certainly has the run or branch."""
    with transaction.atomic():
        _lock_parent(cursor)
        _fenced(cursor)
        yield


def _hands_off(cursor: Cursor, step: Any) -> bool:
    """Whether another run does the work of this step."""
    return getattr(step, "detach", False) and cursor.run.detached_step != cursor.step_key


def _build_of(cursor: Cursor, kind: str) -> str:
    """The build to record for this attempt: of every undo, and of a step with an effect in the
    run that does its work. ``confirm`` only asks, so it has none."""
    ran_effect = kind == StepKind.COMPENSATION
    if kind == StepKind.FORWARD:
        step = cursor.defn.steps[cursor.step_key]
        ran_effect = effects.has_effect(step) and not _hands_off(cursor, step)
    return cursor.step_build if ran_effect else ""


def _step_row(
    cursor: Cursor,
    step_key: str,
    status: str,
    *,
    kind: str = StepKind.FORWARD,
    attempt: int | None = None,
    failure: Failure | None = None,
    http_status: int | None = None,
    duration_ms: int = 0,
    retry_delay_ms: int | None = None,
    next_step: str = "",
    branch_key: str | None = None,
    case: int | None = None,
    checks: str = "",
) -> dict[str, Any]:
    return {
        "branch_key": cursor.branch_key if branch_key is None else branch_key,
        "step_key": step_key,
        "kind": kind,
        "attempt": cursor.attempt if attempt is None else attempt,
        "status": status,
        "error_category": failure.category.value if failure else "",
        "error_code": failure.code if failure else "",
        "http_status": http_status,
        "duration_ms": duration_ms,
        "retry_delay_ms": retry_delay_ms,
        "next_step_key": next_step,
        "case": case,
        "checks": checks,
        "started_at": cursor.step_started,
        "claimed_by": tracing.WORKER,
        "build_id": _build_of(cursor, kind),
    }


def _record(cursor: Cursor, step_key: str, status: str, **details: Any) -> None:
    """Write one step row. No savepoint: a duplicate row means this worker lost the run, and
    the error unwinds the whole transaction."""
    _flush_pending(cursor)
    row = _step_row(cursor, step_key, status, **details)
    try:
        FlowStepRun.objects.create(run=cursor.run, **row)
    except IntegrityError as exc:
        raise StaleClaim("duplicate step row") from exc
    _export_span(cursor, row)


def _succeed_step(
    cursor: Cursor,
    next_step: str,
    *,
    step_status: str = StepStatus.SUCCEEDED,
    http_status: int | None = None,
    duration_ms: int = 0,
    fuse: bool = False,
    case: int | None = None,
    checks: str = "",
    **fields: Any,
) -> None:
    """Record first, then update the cursor row: branch transactions take the run's key-share
    lock before their own row lock, matching the join's lock order.

    A step with no effect outside memory (``fuse``) is only queued: the queue is written in the
    same transaction as the next write, so a run of such steps costs one commit. A crash before
    that replays them, which is safe because they have no effect."""
    if fuse and cursor.branch is None and not fields and step_status == StepStatus.SUCCEEDED:
        cursor.pending.append(
            _step_row(
                cursor,
                cursor.step_key,
                step_status,
                next_step=next_step,
                case=case,
                checks=checks,
            )
        )
        cursor.step_key = next_step
        cursor.attempt = 1
        return
    with transaction.atomic():
        _record(
            cursor,
            cursor.step_key,
            step_status,
            http_status=http_status,
            duration_ms=duration_ms,
            next_step=next_step,
            case=case,
            checks=checks,
        )
        _fenced(cursor, current_step=next_step, step_attempt=1, vars=cursor.vars, **fields)
    cursor.step_key = next_step
    cursor.attempt = 1


def _lock_parent(cursor: Cursor) -> None:
    """Branches that may end take the run lock first, so joins cannot deadlock."""
    if cursor.branch is not None:
        fanout.lock_run(cursor.run.pk)


def _step_failed(
    cursor: Cursor,
    step: Any,
    failure: Failure,
    *,
    http_status: int | None = None,
    duration_ms: int = 0,
    checks: str = "",
    **fields: Any,
) -> bool:
    """Route to ``on_error`` or end the run or branch. Return True if the cursor can continue."""
    target = steps.error_route(getattr(step, "on_error", None), failure)
    with transaction.atomic():
        if target is None:
            _lock_parent(cursor)
        _record(
            cursor,
            cursor.step_key,
            StepStatus.FAILED,
            failure=failure,
            http_status=http_status,
            duration_ms=duration_ms,
            next_step=target or "",
            checks=checks,
        )
        if target is not None:
            _fenced(cursor, current_step=target, step_attempt=1, vars=cursor.vars, **fields)
            cursor.step_key = target
            cursor.attempt = 1
            return True
        _terminal_failure(cursor, failure)
        return False


def _terminal_failure(cursor: Cursor, failure: Failure) -> None:
    if cursor.branch is not None:
        cursor.branch.vars = cursor.vars
        fanout.finish_branch(cursor.branch, cursor.epoch, BranchStatus.FAILED, failure.code)
        return
    run = cursor.run
    with transaction.atomic():
        _assert_fenced(cursor)
        fanout.cancel_branches(run.pk)
        final = no_return.passed(run, cursor.defn)
        # A branch that still works may yet change something, so version 2 waits for it, even
        # if nothing will be undone.
        waits = run.semantics_version >= versions.SAFE_UNDO and fanout.has_running_branches(run.pk)
        undoes = not final and any(True for _ in undo.pending(run, cursor.defn))
        fields: dict[str, Any] = {
            "error_code": failure.code,
            "error_category": failure.category.value,
            "failed_step": cursor.step_key,
            "vars": cursor.vars,
            "join_state": JoinState.NONE,
        }
        if waits or undoes:
            _fenced(
                cursor,
                status=RunStatus.COMPENSATING,
                resume_at=clock.now(),
                step_attempt=1,
                **fields,
            )
            schedule("run", run.pk)
        else:
            _end_run(cursor, RunStatus.FAILED, needs_attention=final, **fields)


def _end_run(cursor: Cursor, status: str, **fields: Any) -> None:
    with in_transaction():
        _flush_pending(cursor)
        finalize.end_run(cursor.run, cursor.epoch, status, **fields)


def _release(cursor: Cursor, status: str) -> None:
    """Out of time budget: hand the work back to the queue."""
    _fenced(cursor, status=status, resume_at=clock.now(), vars=cursor.vars)
    schedule("branch" if cursor.branch is not None else "run", cursor.row.pk)


# ----------------------------------------------------------------------------- helpers


def _apply_save(cursor: Cursor, refs: dict[str, str], response: Any) -> Failure | None:
    if not refs:
        return None
    try:
        cursor.vars = steps.save(refs, response, cursor.vars)
    except steps.StepFailed as exc:
        return exc.failure
    return None


def _dump_output(spec: registry.ActionSpec, raw: Any) -> dict[str, Any]:
    if isinstance(raw, BaseModel):
        return raw.model_dump(mode="json")
    if raw is None:
        return {}
    return spec.output.model_validate(raw).model_dump(mode="json")


def _call_action(
    cursor: Cursor,
    spec: registry.ActionSpec,
    values: dict[str, Any],
    suffix: str = "",
    save: dict[str, str] | None = None,
) -> tuple[dict[str, Any] | None, Failure | None]:
    """Run an action in a savepoint so a failure rolls back its own writes. With ``save``, that
    includes a failure to save the result."""
    try:
        argument = spec.input.model_validate(values)
    except ValidationError:
        return None, Failure("ACTION_INPUT_INVALID", ErrorCategory.VALIDATION)
    context = ActionContext(
        run_pk=str(cursor.run.pk),
        step_key=cursor.step_key,
        branch_key=cursor.branch_key,
        scope=cursor.run.scope,
        principal=cursor.principal,
        idempotency_key=cursor.idempotency_key(suffix),
        trace_id=cursor.run.trace_id,
        seconds_remaining=cursor.seconds_remaining(),
        span_id=cursor.span_id(),
    )
    try:
        with transaction.atomic():
            started = time.monotonic()
            raw = spec.func(context, argument)
            if time.monotonic() - started > spec.timeout_seconds:
                raise ActionTimeout(spec.name)
            output = _dump_output(spec, raw)
            if save:
                failure = _apply_save(cursor, save, output)
                if failure is not None:
                    raise SaveFailed(failure)
            return output, None
    except SaveFailed as exc:
        return None, exc.failure
    except ActionTimeout:
        return None, Failure("ACTION_TIMEOUT", ErrorCategory.UNAVAILABLE)
    except ActionError as exc:
        return None, Failure(exc.code, exc.category)
    except ValidationError:
        return None, Failure("ACTION_OUTPUT_INVALID", ErrorCategory.INTERNAL)
    except Exception:  # noqa: BLE001 - host action code is untrusted at this boundary
        logger.exception("Action %s crashed", spec.name)
        return None, Failure(ACTION_CRASHED, ErrorCategory.INTERNAL)


# ----------------------------------------------------------------------------- handlers


def _spawn_detached(cursor: Cursor, step: ActionStep | RequestStep) -> bool:
    """Start the step as an independent child run and move on. Idempotent per step."""
    parent = cursor.run
    now = clock.now()
    key = f"detach:{cursor.idempotency_key()}"
    child = FlowRun(
        flow_id=parent.flow_id,
        version_id=parent.version_id,
        semantics_version=parent.semantics_version,
        scope=parent.scope,
        current_step=cursor.step_key,
        input=parent.input,
        vars=cursor.vars,
        idempotency_key=key,
        input_hash=parent.input_hash,
        trace_id=parent.trace_id,
        requested_by_kind=parent.requested_by_kind,
        requested_by_id=parent.requested_by_id,
        principal_permissions=parent.principal_permissions,
        trigger_kind="DETACHED",
        parent_run=parent,
        detached_step=cursor.step_key,
        deadline_at=now + timedelta(seconds=cursor.defn.limits.deadline_seconds),
    )
    with transaction.atomic():
        try:
            with transaction.atomic():
                child.save(force_insert=True)
        except IntegrityError:
            child = None
        if child is not None:
            schedule("run", child.pk)
        _succeed_step(cursor, step.next)
    return True


def _handle_action(cursor: Cursor, step: ActionStep) -> bool:
    if _hands_off(cursor, step):
        return _spawn_detached(cursor, step)
    spec = registry.get_action(step.action)
    if spec is None:
        return _step_failed(cursor, step, Failure("ACTION_NOT_REGISTERED", ErrorCategory.INTERNAL))
    if not cursor.principal.has(spec.permission):
        return _step_failed(cursor, step, Failure("ACTION_FORBIDDEN", ErrorCategory.FORBIDDEN))
    try:
        values = resolve_structure(step.with_, cursor.context())
    except ReferenceMissing:
        return _step_failed(cursor, step, Failure("REFERENCE_MISSING", ErrorCategory.VALIDATION))
    with transaction.atomic():
        _assert_fenced(cursor)
        if step.no_return:
            no_return.enter(cursor.run)
        if cursor.run.semantics_version >= versions.SAFE_UNDO:
            _, failure = _call_action(cursor, spec, values, save=step.save)
        else:
            output, failure = _call_action(cursor, spec, values)
            if failure is None:
                failure = _apply_save(cursor, step.save, output)
        if failure is not None:
            return _step_failed(cursor, step, failure)
        _succeed_step(cursor, step.next)
        return True


def _receipt(cursor: Cursor, step: RequestStep) -> receipts.ReceiptKey | None:
    """Where this attempt is written down, if it has to be."""
    if cursor.run.semantics_version < versions.SAFE_UNDO:
        return None
    if not effects.changes_something(step.method):
        return None
    return receipts.ReceiptKey(cursor.run.pk, cursor.branch_key, cursor.step_key, cursor.attempt)


def _request_failed(
    cursor: Cursor,
    step: RequestStep,
    receipt: receipts.ReceiptKey | None,
    failure: Failure,
    *,
    http_status: int | None = None,
    duration_ms: int = 0,
) -> bool:
    """The step has no attempts left. If the service knows its result, it succeeds after all.

    If the worker dies while it asks, the next one no longer knows ``failure`` and reports
    ``REQUEST_OUTCOME_UNKNOWN`` for a request that cannot be sent again."""
    answer = None
    if receipt is not None and step.confirm is not None and receipt.is_uncertain():
        answer = confirm.ask(
            cursor.run,
            step,
            context=cursor.context(),
            idempotency_key=cursor.idempotency_key("confirm"),
            seconds_remaining=cursor.seconds_remaining(),
            traceparent=tracing.format_traceparent(cursor.run.trace_id, cursor.span_id()),
        )
    if answer is None or answer.saved is None:
        if answer is not None:
            logger.info(
                "Run %s, step %s failed with %s; confirm did not find a result (%s)",
                cursor.run.pk,
                cursor.step_key,
                failure.code,
                answer.failure.code,
            )
        return _step_failed(cursor, step, failure, http_status=http_status, duration_ms=duration_ms)
    logger.info(
        "Run %s, step %s failed with %s; confirm found its result",
        cursor.run.pk,
        cursor.step_key,
        failure.code,
    )
    cursor.vars = {**cursor.vars, **answer.saved}
    with _claimed(cursor):
        receipt.confirmed(answer.saved)
        _succeed_step(
            cursor,
            step.next,
            http_status=answer.result.http_status,
            duration_ms=duration_ms + answer.result.duration_ms,
        )
    return True


def _handle_request(cursor: Cursor, step: RequestStep) -> bool:
    if _hands_off(cursor, step):
        return _spawn_detached(cursor, step)
    receipt = _receipt(cursor, step)
    known = receipt.find() if receipt is not None else None
    if known is not None and known.state != ReceiptState.VOID:
        # That worker did the work, unless this one sends the request again.
        cursor.step_build = known.build_id or conf.UNKNOWN_BUILD
    if known is not None and known.state == ReceiptState.DONE:
        cursor.vars = {**cursor.vars, **known.saved}
        _succeed_step(cursor, step.next)
        return True
    if (
        known is not None
        and known.state != ReceiptState.VOID
        and not effects.repeatable(step.method, step.idempotent)
    ):
        with _claimed(cursor):
            receipt.failed(known, had_no_effect=False)
        unknown = Failure(OUTCOME_UNKNOWN, ErrorCategory.UNAVAILABLE)
        return _request_failed(cursor, step, receipt, unknown)

    def before_send() -> None:
        if receipt is None:
            return
        with _claimed(cursor):
            cancelled = step.no_return and no_return.was_cancelled(cursor.run)
            if not cancelled:
                cursor.step_build = conf.build_id()
                receipt.sending(known, build_id=cursor.step_build)
        if cancelled:
            raise no_return.CancelledInTime

    result = execute_request(
        step,
        context=cursor.context(),
        scope=cursor.run.scope,
        idempotency_key=cursor.idempotency_key(),
        seconds_remaining=cursor.seconds_remaining(),
        attempt=cursor.attempt,
        max_attempts=step.retry.max_attempts,
        traceparent=tracing.format_traceparent(cursor.run.trace_id, cursor.span_id()),
        before_send=before_send,
    )
    failure = _apply_save(cursor, step.save, result.response) if result.ok else result.failure
    if receipt is not None:
        with _claimed(cursor):
            if failure is None:
                receipt.succeeded({name: cursor.vars[name] for name in step.save})
            else:
                receipt.failed(
                    known,
                    had_no_effect=effects.had_no_effect(
                        sent=result.sent, status=result.http_status
                    ),
                )
    if result.ok:
        if failure is not None:
            return _request_failed(cursor, step, receipt, failure, http_status=result.http_status)
        _succeed_step(
            cursor, step.next, http_status=result.http_status, duration_ms=result.duration_ms
        )
        return True
    failure = failure or Failure("REQUEST_FAILED", ErrorCategory.INTERNAL)
    decision = RetryDecision(False)
    if result.outcome is not None:
        decision = decide_retry(
            step.retry,
            attempt=cursor.attempt,
            outcome=result.outcome,
            method=step.method or "POST",
            idempotent=step.idempotent,
        )
    if decision.retry:
        wake = resume_time(decision.delay_seconds)
        if wake < cursor.run.deadline_at:
            _park_for_retry(cursor, failure, result.http_status, result.duration_ms, decision, wake)
            return False
    return _request_failed(
        cursor,
        step,
        receipt,
        failure,
        http_status=result.http_status,
        duration_ms=result.duration_ms,
    )


def _park_for_retry(
    cursor: Cursor,
    failure: Failure,
    http_status: int | None,
    duration_ms: int,
    decision: RetryDecision,
    wake: Any,
    *,
    kind: str = StepKind.FORWARD,
    status: str = RunStatus.WAITING,
    branch_key: str | None = None,
) -> None:
    with transaction.atomic():
        _record(
            cursor,
            cursor.step_key,
            StepStatus.RETRYING,
            kind=kind,
            failure=failure,
            http_status=http_status,
            duration_ms=duration_ms,
            retry_delay_ms=int(decision.delay_seconds * 1000),
            branch_key=branch_key,
        )
        _fenced(
            cursor,
            status=status,
            resume_at=wake,
            step_attempt=cursor.attempt + 1,
            vars=cursor.vars,
        )
    cursor.attempt += 1


def _handle_decision(cursor: Cursor, step: DecisionStep) -> bool:
    cases = ((case.when, case.goto) for case in step.cases)
    try:
        chosen = steps.choose(cases, step.default, cursor.context())
    except steps.DecisionFailed as exc:
        return _step_failed(cursor, step, exc.failure, checks=exc.checks)
    _succeed_step(cursor, chosen.target, fuse=True, case=chosen.case, checks=chosen.checks)
    return True


def _handle_publish(cursor: Cursor, step: PublishStep) -> bool:
    """Queue the message in the step's own transaction. Nothing leaves the process here."""
    context = cursor.context()
    try:
        key = resolve_structure(step.key, context) if step.key else ""
        payload = resolve_structure(step.payload, context)
        headers = resolve_structure(step.headers, context)
    except ReferenceMissing:
        return _step_failed(cursor, step, Failure("REFERENCE_MISSING", ErrorCategory.VALIDATION))
    run = cursor.run
    headers = {
        **{str(name): str(value) for name, value in headers.items()},
        "traceparent": tracing.format_traceparent(run.trace_id, cursor.span_id()),
        "x-flow": run.flow.slug,
        "x-run-id": str(run.pk),
        "x-step": cursor.step_key,
    }
    with transaction.atomic():
        _assert_fenced(cursor)
        if step.no_return:
            no_return.enter(cursor.run)
        try:
            with transaction.atomic():
                FlowOutbox.objects.create(
                    run=run,
                    branch_key=cursor.branch_key,
                    step_key=cursor.step_key,
                    scope=run.scope,
                    topic=step.topic,
                    key="" if key is None else str(key),
                    payload=steps.json_value(payload),
                    headers=headers,
                    next_attempt_at=clock.now(),
                )
        except IntegrityError as exc:
            raise StaleClaim("message already queued") from exc
        _succeed_step(cursor, step.next)
    return True


def _handle_compute(cursor: Cursor, step: ComputeStep) -> bool:
    try:
        cursor.vars = steps.compute(step.set, cursor.run.input, cursor.vars)
    except steps.StepFailed as exc:
        return _step_failed(cursor, step, exc.failure)
    _succeed_step(cursor, step.next, fuse=True)
    return True


def _handle_delay(cursor: Cursor, step: DelayStep) -> bool:
    if step.seconds == 0:
        _succeed_step(cursor, step.next, fuse=True)
        return True
    wake = clock.now() + timedelta(seconds=step.seconds)
    _succeed_step(cursor, step.next, status=RunStatus.WAITING, resume_at=wake)
    return False


def _handle_await(cursor: Cursor, step: AwaitSignalStep) -> bool:
    run = cursor.run
    signal = (
        FlowSignal.objects.filter(run=run, name=step.signal, consumed_at__isnull=True)
        .order_by("pk")
        .first()
    )
    if signal is not None:
        with transaction.atomic():
            consumed = FlowSignal.objects.filter(pk=signal.pk, consumed_at__isnull=True).update(
                consumed_at=clock.now()
            )
            if consumed != 1:
                raise StaleClaim("signal already consumed")
            failure = _apply_save(cursor, step.save, signal.payload)
            if failure is not None:
                return _step_failed(cursor, step, failure, awaiting_signal="", wait_deadline=None)
            _succeed_step(cursor, step.next, awaiting_signal="", wait_deadline=None)
        return True
    now = clock.now()
    if run.wait_deadline is not None and now >= run.wait_deadline:
        if step.on_timeout is not None:
            _succeed_step(
                cursor,
                step.on_timeout,
                step_status=StepStatus.TIMED_OUT,
                awaiting_signal="",
                wait_deadline=None,
            )
            return True
        return _step_failed(
            cursor,
            step,
            Failure("SIGNAL_TIMEOUT", ErrorCategory.UNAVAILABLE),
            awaiting_signal="",
            wait_deadline=None,
        )
    deadline = run.wait_deadline
    if deadline is None and step.timeout_seconds:
        deadline = now + timedelta(seconds=step.timeout_seconds)
    with transaction.atomic():
        _fenced(
            cursor,
            status=RunStatus.WAITING,
            awaiting_signal=step.signal,
            wait_deadline=deadline,
            resume_at=deadline,
            vars=cursor.vars,
        )
        late = FlowSignal.objects.filter(
            run=run, name=step.signal, consumed_at__isnull=True
        ).exists()
        if late:
            _fenced(cursor, resume_at=now)
            schedule("run", run.pk)
    return False


def _handle_fork(cursor: Cursor, step: ParallelStep | ForEachStep) -> bool:
    run = cursor.run
    if run.join_state != JoinState.NONE:
        return _handle_join(cursor, step)
    try:
        branches = fanout.plan_fork(cursor.vars, run.input, cursor.step_key, step)
    except steps.StepFailed as exc:
        return _step_failed(cursor, step, exc.failure)
    if not branches:
        cursor.vars = {**cursor.vars, cursor.step_key: []}
        _succeed_step(cursor, step.next)
        return True
    join_seconds = min(
        step.join.timeout_seconds or conf.get("DEFAULT_JOIN_TIMEOUT_SECONDS"),
        conf.get("MAX_WAIT_SECONDS"),
    )
    deadline = clock.now() + timedelta(seconds=join_seconds)
    with transaction.atomic():
        _fenced(
            cursor,
            status=RunStatus.FORKED,
            join_state=JoinState.OPEN,
            join_deadline=deadline,
            resume_at=deadline,
            vars=cursor.vars,
        )
        for branch in branches:
            branch.run = run
        FlowBranchRun.objects.bulk_create(branches)
        _record(cursor, cursor.step_key, StepStatus.FORKED, attempt=0)
        for branch in branches:
            if branch.status == BranchStatus.PENDING:
                schedule("branch", branch.pk)
    return False


def _handle_join(cursor: Cursor, step: ParallelStep | ForEachStep) -> bool:
    run = cursor.run
    counts = fanout._counts(run.pk, cursor.step_key)
    decision = fanout.evaluate_join(step.join, counts)
    expired = run.join_deadline is not None and clock.now() >= run.join_deadline
    reset = {"join_state": JoinState.NONE, "join_deadline": None}
    if run.join_state == JoinState.OPEN and decision == "open":
        if not expired:
            with transaction.atomic():
                _fenced(cursor, status=RunStatus.FORKED, resume_at=run.join_deadline)
            return False
        with transaction.atomic():
            fanout.cancel_branches(run.pk, cursor.step_key)
        return _step_failed(
            cursor, step, Failure(forks.JOIN_TIMEOUT, ErrorCategory.UNAVAILABLE), **reset
        )
    outcomes = fanout.branch_outcomes(run.pk, cursor.step_key)
    if decision == "ok":
        results = forks.results(step, outcomes, run.vars)
        cursor.vars = {**cursor.vars, cursor.step_key: results}
        _succeed_step(cursor, step.next, **reset)
        return True
    failure = Failure(forks.first_failure(outcomes), ErrorCategory.INTERNAL)
    return _step_failed(cursor, step, failure, **reset)


def _handle_end(cursor: Cursor, step: EndStep) -> bool:
    if step.error_code:
        with transaction.atomic():
            _record(cursor, cursor.step_key, StepStatus.SUCCEEDED)
            _terminal_failure(cursor, Failure(step.error_code, ErrorCategory.VALIDATION))
        return False
    output = {}
    for name, ref in cursor.defn.output.items():
        value = resolve_path(ref, cursor.context()) if is_ref(ref) else ref
        output[name] = None if value is MISSING else value
    with transaction.atomic():
        _record(cursor, cursor.step_key, StepStatus.SUCCEEDED)
        _end_run(cursor, RunStatus.SUCCEEDED, outcome=step.outcome, output=output, vars=cursor.vars)
    return False


def _handle_branch_end(cursor: Cursor, step: BranchEndStep) -> bool:
    with transaction.atomic():
        _lock_parent(cursor)
        _record(cursor, cursor.step_key, StepStatus.SUCCEEDED)
        cursor.branch.vars = cursor.vars
        fanout.finish_branch(cursor.branch, cursor.epoch, BranchStatus.SUCCEEDED)
    return False


_HANDLERS = {
    ActionStep: _handle_action,
    RequestStep: _handle_request,
    DecisionStep: _handle_decision,
    PublishStep: _handle_publish,
    ComputeStep: _handle_compute,
    DelayStep: _handle_delay,
    AwaitSignalStep: _handle_await,
    ParallelStep: _handle_fork,
    ForEachStep: _handle_fork,
    EndStep: _handle_end,
    BranchEndStep: _handle_branch_end,
}


def _loop(cursor: Cursor) -> None:
    while True:
        if clock.now() >= cursor.run.deadline_at:
            with transaction.atomic():
                _lock_parent(cursor)
                _terminal_failure(
                    cursor, Failure("RUN_DEADLINE_EXCEEDED", ErrorCategory.UNAVAILABLE)
                )
            return
        if (
            cursor.branch is not None
            and FlowBranchRun.objects.filter(pk=cursor.branch.pk, cancel_requested=True).exists()
        ):
            cursor.branch.vars = cursor.vars
            fanout.finish_branch(cursor.branch, cursor.epoch, BranchStatus.CANCELLED)
            return
        if cursor.over_budget():
            _release(cursor, BranchStatus.PENDING)
            return
        if cursor.run.detached_step and cursor.step_key != cursor.run.detached_step:
            _end_run(cursor, RunStatus.SUCCEEDED, outcome="detached_done", vars=cursor.vars)
            return
        step = cursor.defn.steps[cursor.step_key]
        cursor.step_started = clock.now()
        cursor.step_build = conf.build_id()
        try:
            goes_on = _HANDLERS[type(step)](cursor, step)
        except no_return.CancelledInTime:
            _terminal_failure(cursor, RUN_CANCELLED)
            return
        if not goes_on:
            return


# ----------------------------------------------------------------------------- compensation


def _compensation_loop(cursor: Cursor) -> None:
    run = cursor.run
    settled = run.semantics_version < versions.SAFE_UNDO
    while True:
        if cursor.over_budget():
            _release(cursor, RunStatus.COMPENSATING)
            return
        if fanout.has_running_branches(run.pk):
            with transaction.atomic():
                _fenced(
                    cursor,
                    status=RunStatus.COMPENSATING,
                    resume_at=clock.now() + timedelta(seconds=conf.get("DRAIN_POLL_SECONDS")),
                )
            return
        if not settled:
            with _claimed(cursor):
                undo.give_up_unanswered(run)
                final = no_return.passed(run, cursor.defn)
            if final:
                _end_run(cursor, RunStatus.FAILED, needs_attention=True)
                return
            settled = True
        row = next(undo.pending(run, cursor.defn), None)
        if row is None:
            if undo.was_needed(run):
                _end_run(cursor, RunStatus.COMPENSATED)
            else:
                _end_run(cursor, RunStatus.FAILED)
            return
        compensation = row.step.compensate
        cursor.step_key = row.step_key
        cursor.step_started = clock.now()
        cursor.step_build = conf.build_id()
        context = _undo_context(cursor, row)
        answer = _ask_before_undo(cursor, row, context)
        if answer is not None and answer.saved is not None:
            with _claimed(cursor):
                _undo_receipt(cursor, row).confirmed(answer.saved)
                _undo_done(cursor, row, answer.result, kind=StepKind.CONFIRM)
            continue
        kind = StepKind.COMPENSATION
        if answer is None or not row.needs_the_result:
            failure, http_status, duration_ms, outcome = _run_compensation(
                cursor, compensation, context, row.branch_key
            )
        elif answer.absent:
            _undo_done(cursor, row, answer.result, status=StepStatus.SKIPPED)
            continue
        else:
            kind = StepKind.CONFIRM
            result = answer.result
            failure, http_status = answer.failure, result.http_status
            duration_ms, outcome = result.duration_ms, result.outcome
        if failure is None:
            result = RequestResult(ok=True, http_status=http_status, duration_ms=duration_ms)
            _undo_done(cursor, row, result)
            continue
        decision = _decide_undo_retry(cursor, row, kind, failure, http_status, outcome)
        if decision.retry:
            _park_for_retry(
                cursor,
                failure,
                http_status,
                duration_ms,
                decision,
                resume_time(decision.delay_seconds),
                kind=kind,
                status=RunStatus.COMPENSATING,
                branch_key=row.branch_key,
            )
            return
        with transaction.atomic():
            _record(
                cursor,
                row.step_key,
                StepStatus.FAILED,
                kind=kind,
                failure=failure,
                http_status=http_status,
                duration_ms=duration_ms,
                branch_key=row.branch_key,
            )
            _end_run(cursor, RunStatus.COMPENSATION_FAILED, needs_attention=True)
        return


def _undo_done(
    cursor: Cursor,
    row: undo.Undo,
    result: RequestResult,
    *,
    kind: str = StepKind.COMPENSATION,
    status: str = StepStatus.SUCCEEDED,
) -> None:
    """Record what is settled about undoing a step. What comes next has all its attempts."""
    # An undo that did not wait for the answer has used some of its attempts already.
    starts_over = kind == StepKind.COMPENSATION or row.needs_the_result
    with transaction.atomic():
        _record(
            cursor,
            row.step_key,
            status,
            kind=kind,
            http_status=result.http_status,
            duration_ms=result.duration_ms,
            branch_key=row.branch_key,
        )
        if starts_over:
            _fenced(cursor, step_attempt=1)
    if starts_over:
        cursor.attempt = 1


def _undo_context(cursor: Cursor, row: undo.Undo) -> dict[str, Any]:
    known = cursor.vars
    if row.branch_key:
        fork_step, _, name = row.branch_key.partition(":")
        branch = FlowBranchRun.objects.filter(
            run=cursor.run, step_key=fork_step, branch_key=name
        ).values_list("vars", flat=True)
        found = branch.first()
        known = found if found is not None else cursor.vars
    return {"input": cursor.run.input, "vars": {**known, **row.effect.saved}}


def _undo_receipt(cursor: Cursor, row: undo.Undo) -> receipts.ReceiptKey:
    return receipts.ReceiptKey(cursor.run.pk, row.branch_key, row.step_key, cursor.attempt)


def _ask_before_undo(
    cursor: Cursor, row: undo.Undo, context: dict[str, Any]
) -> confirm.Answer | None:
    """None if there is nothing to ask."""
    if not row.effect.uncertain:
        return None
    return confirm.ask(
        cursor.run,
        row.step,
        context=context,
        idempotency_key=":".join([str(cursor.run.pk), row.branch_key, row.step_key, "confirm"]),
        seconds_remaining=UNDO_SECONDS,
    )


def _decide_undo_retry(
    cursor: Cursor,
    row: undo.Undo,
    kind: str,
    failure: Failure,
    http_status: int | None,
    outcome: Outcome | None,
) -> RetryDecision:
    keeps_trying = cursor.run.semantics_version >= versions.SAFE_UNDO
    later = keeps_trying and undo.may_work_later(failure, http_status)
    if outcome is None:
        if not later:
            return RetryDecision(False)
        outcome = Outcome(kind="response", status=http_status, category=failure.category)
    compensation = row.step.compensate
    method = getattr(compensation, "method", None) or "POST"
    if not keeps_trying:
        return decide_retry(
            compensation.retry,
            attempt=cursor.attempt,
            outcome=outcome,
            method=method,
            idempotent=True,
        )
    if not later and has_default_retry(compensation):
        return RetryDecision(False)
    return decide_undo_retry(
        compensation.retry,
        attempt=cursor.attempt,
        outcome=outcome,
        method=method,
        unavailable=later,
        since=undo.began(cursor.run, row, kind) or cursor.step_started,
    )


def _run_compensation(
    cursor: Cursor, compensation: Any, context: dict[str, Any], composite: str
) -> tuple[Failure | None, int | None, int, Outcome | None]:
    suffix = "compensate"
    if compensation.type == "request":
        result = execute_request(
            compensation,
            context=context,
            scope=cursor.run.scope,
            idempotency_key=":".join([str(cursor.run.pk), composite, cursor.step_key, suffix]),
            seconds_remaining=UNDO_SECONDS,
            attempt=cursor.attempt,
            max_attempts=compensation.retry.max_attempts,
        )
        worked = result.ok
        if cursor.run.semantics_version >= versions.SAFE_UNDO:
            worked = undo.has_worked(compensation, result)
        return (
            None if worked else result.failure,
            result.http_status,
            result.duration_ms,
            result.outcome,
        )
    spec = registry.get_action(compensation.action)
    if spec is None:
        return Failure("ACTION_NOT_REGISTERED", ErrorCategory.INTERNAL), None, 0, None
    try:
        values = resolve_structure(compensation.with_, context)
    except ReferenceMissing:
        return Failure("REFERENCE_MISSING", ErrorCategory.VALIDATION), None, 0, None
    with transaction.atomic():
        _assert_fenced(cursor)
        _, failure = _call_action(cursor, spec, values, suffix)
    outcome = None
    if failure is not None:
        outcome = Outcome(kind="response", category=failure.category)
    return failure, None, 0, outcome


# ----------------------------------------------------------------------------- claiming


def _principal(run: FlowRun) -> Principal | None:
    loader = conf.get_hook("PRINCIPAL_LOADER")
    if loader is not None and run.requested_by_kind:
        return loader(run.requested_by_kind, run.requested_by_id)
    return Principal(
        kind=run.requested_by_kind,
        id=run.requested_by_id,
        permissions=frozenset(run.principal_permissions),
    )


def _run_due(now: Any) -> Q:
    stale = now - timedelta(seconds=conf.get("STALE_CLAIM_SECONDS"))
    return (
        Q(status=RunStatus.PENDING) & (Q(resume_at__isnull=True) | Q(resume_at__lte=now))
        | Q(
            status__in=[RunStatus.WAITING, RunStatus.FORKED, RunStatus.COMPENSATING],
            resume_at__lte=now,
        )
        | Q(status__in=[RunStatus.WAITING, RunStatus.FORKED], deadline_at__lte=now)
        | Q(
            status__in=[RunStatus.RUNNING, RunStatus.COMPENSATING],
            resume_at__isnull=True,
            heartbeat_at__lt=stale,
        )
    )


def run_due_q(now: Any) -> Q:
    return _run_due(now)


def _branch_due(now: Any) -> Q:
    stale = now - timedelta(seconds=conf.get("STALE_CLAIM_SECONDS"))
    return (
        Q(status=BranchStatus.PENDING) & (Q(resume_at__isnull=True) | Q(resume_at__lte=now))
        | Q(status=BranchStatus.WAITING, resume_at__lte=now)
        | Q(status=BranchStatus.RUNNING, heartbeat_at__lt=stale)
    )


def branch_due_q(now: Any) -> Q:
    return _branch_due(now)


def _run_claim_values(now: datetime) -> dict[str, Any]:
    stale = now - timedelta(seconds=conf.get("STALE_CLAIM_SECONDS"))
    reclaim = Q(
        status__in=[RunStatus.RUNNING, RunStatus.COMPENSATING],
        resume_at__isnull=True,
        heartbeat_at__lt=stale,
    )
    return {
        "status": Case(
            When(status=RunStatus.COMPENSATING, then=Value(RunStatus.COMPENSATING)),
            default=Value(RunStatus.RUNNING),
            output_field=CharField(),
        ),
        "claim_epoch": F("claim_epoch") + 1,
        "heartbeat_at": now,
        "resume_at": None,
        "requeues": Case(
            When(reclaim, then=F("requeues") + 1),
            default=F("requeues"),
            output_field=IntegerField(),
        ),
    }


def _branch_claim_values(now: datetime) -> dict[str, Any]:
    stale = now - timedelta(seconds=conf.get("STALE_CLAIM_SECONDS"))
    reclaim = Q(status=BranchStatus.RUNNING, heartbeat_at__lt=stale)
    return {
        "status": BranchStatus.RUNNING,
        "claim_epoch": F("claim_epoch") + 1,
        "heartbeat_at": now,
        "resume_at": None,
        "requeues": Case(
            When(reclaim, then=F("requeues") + 1),
            default=F("requeues"),
            output_field=IntegerField(),
        ),
    }


def _claim_run(pk: Any) -> FlowRun | None:
    now = clock.now()
    updated = FlowRun.objects.filter(pk=pk).filter(_run_due(now)).update(**_run_claim_values(now))
    if updated != 1:
        return None
    return FlowRun.objects.select_related("flow", "version").get(pk=pk)


def claim_due_runs(limit: int) -> list[FlowRun]:
    """Claim up to ``limit`` due runs in one statement, oldest first. Rows another worker holds
    are skipped, so workers never list or fight over the same rows."""
    now = clock.now()
    with transaction.atomic():
        locked = (
            FlowRun.objects.filter(_run_due(now))
            .order_by(F("resume_at").asc(nulls_first=True), "created_at")
            .select_for_update(skip_locked=True, of=("self",))
            .values_list("pk", flat=True)[:limit]
        )
        pks = list(locked)
        if not pks:
            return []
        FlowRun.objects.filter(pk__in=pks).update(**_run_claim_values(now))
    claimed = FlowRun.objects.select_related("flow", "version").in_bulk(pks)
    return [claimed[pk] for pk in pks]


def claim_due_branches(limit: int) -> list[FlowBranchRun]:
    now = clock.now()
    with transaction.atomic():
        locked = (
            FlowBranchRun.objects.filter(_branch_due(now))
            .order_by(F("resume_at").asc(nulls_first=True), "step_key", "item_index", "branch_key")
            .select_for_update(skip_locked=True, of=("self",))
            .values_list("pk", flat=True)[:limit]
        )
        pks = list(locked)
        if not pks:
            return []
        FlowBranchRun.objects.filter(pk__in=pks).update(**_branch_claim_values(now))
    claimed = FlowBranchRun.objects.select_related("run", "run__version").in_bulk(pks)
    return [claimed[pk] for pk in pks]


def _claim_branch(pk: Any) -> FlowBranchRun | None:
    now = clock.now()
    updated = (
        FlowBranchRun.objects.filter(pk=pk)
        .filter(_branch_due(now))
        .update(**_branch_claim_values(now))
    )
    if updated != 1:
        return None
    return FlowBranchRun.objects.select_related("run", "run__version").get(pk=pk)


def advance_run(pk: Any) -> bool:
    """Claim and execute a run. Return False if nothing was due."""
    run = _claim_run(pk)
    if run is None:
        return False
    run_claimed(run)
    return True


def run_claimed(run: FlowRun) -> None:
    """Execute a run this worker has just claimed."""
    pk = run.pk
    defn = parse_definition(run.version.definition)
    principal = _principal(run)
    compensating = run.status == RunStatus.COMPENSATING
    cursor = Cursor(
        run=run,
        branch=None,
        defn=defn,
        step_key=run.current_step,
        attempt=run.step_attempt,
        vars=dict(run.vars),
        epoch=run.claim_epoch,
        principal=principal or Principal(kind="", id=""),
    )
    try:
        if compensating:
            _compensation_loop(cursor)
        elif run.requeues > conf.get("MAX_REQUEUES"):
            _terminal_failure(cursor, Failure("RUN_ABANDONED", ErrorCategory.INTERNAL))
        elif principal is None:
            _terminal_failure(cursor, Failure("PRINCIPAL_REVOKED", ErrorCategory.FORBIDDEN))
        elif run.cancel_requested:
            _terminal_failure(cursor, RUN_CANCELLED)
        else:
            _loop(cursor)
    except (StaleClaim, fanout.StaleBranchClaim):
        logger.info("Run %s was claimed by another worker", pk)


def advance_branch(pk: Any) -> bool:
    branch = _claim_branch(pk)
    if branch is None:
        return False
    branch_claimed(branch)
    return True


def branch_claimed(branch: FlowBranchRun) -> None:
    """Execute a branch this worker has just claimed."""
    pk = branch.pk
    run = branch.run
    principal = _principal(run)
    cursor = Cursor(
        run=run,
        branch=branch,
        defn=parse_definition(run.version.definition),
        step_key=branch.current_step,
        attempt=branch.step_attempt,
        vars=dict(branch.vars),
        epoch=branch.claim_epoch,
        principal=principal or Principal(kind="", id=""),
    )
    try:
        if branch.cancel_requested:
            fanout.finish_branch(branch, branch.claim_epoch, BranchStatus.CANCELLED)
        elif branch.requeues > conf.get("MAX_REQUEUES"):
            _terminal_failure(cursor, Failure("RUN_ABANDONED", ErrorCategory.INTERNAL))
        elif principal is None:
            _terminal_failure(cursor, Failure("PRINCIPAL_REVOKED", ErrorCategory.FORBIDDEN))
        else:
            _loop(cursor)
    except (StaleClaim, fanout.StaleBranchClaim):
        logger.info("Branch %s was claimed by another worker", pk)
