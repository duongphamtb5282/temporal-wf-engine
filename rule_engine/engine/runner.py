"""Step execution. One worker claims a run or branch, executes steps, and writes each step in
one atomic transaction fenced by ``claim_epoch``. A worker that lost its claim cannot write.

Nothing here sleeps. A wait is a row with ``resume_at``; the scheduler wakes it later.
"""

import logging
import time
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from typing import Any

from django.db import IntegrityError, transaction
from django.db.models import Case, CharField, F, IntegerField, Q, QuerySet, Value, When

from .. import clock, conf, tracing
from ..dispatch import schedule
from ..errors import ErrorCategory, Failure
from ..http.retry import resume_time
from ..models import (
    BranchStatus,
    FlowBranchRun,
    FlowRun,
    FlowSignal,
    FlowStepRun,
    JoinState,
    RunStatus,
    StepKind,
    StepStatus,
)
from ..principal import Principal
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
    parse_definition,
)
from ..semantics import forks, steps, versions
from ..semantics.paths import MISSING, is_ref, resolve_path
from . import attempts, fanout, finalize, no_return, receipts, undo
from .attempts import Attempt, StepOutcome, UndoOutcome
from .finalize import StaleClaim
from .transactions import in_transaction

logger = logging.getLogger(__name__)

RUN_CANCELLED = Failure("RUN_CANCELLED", ErrorCategory.CONFLICT)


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
    # The build that did the work of this attempt, if the step has an effect.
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

    def as_attempt(self) -> Attempt:
        """What the step may know. The runtime proves with ``_claimed`` that it has the run."""
        return Attempt(
            run=self.run,
            branch_key=self.branch_key,
            step_key=self.step_key,
            number=self.attempt,
            vars=self.vars,
            principal=self.principal,
            deadline_at=self.run.deadline_at,
            owned=lambda: _claimed(self),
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
def _held(cursor: Cursor) -> Iterator[None]:
    """One transaction for an effect in the database and the step row that tells about it."""
    with transaction.atomic():
        _assert_fenced(cursor)
        yield


@contextmanager
def _claimed(cursor: Cursor) -> Iterator[None]:
    """One transaction in which this worker certainly has the run or branch, before and after a
    request. It also shows that the worker is alive."""
    with transaction.atomic():
        _lock_parent(cursor)
        _fenced(cursor)
        yield


def _hands_off(cursor: Cursor, step: Any) -> bool:
    """Whether another run does the work of this step."""
    return getattr(step, "detach", False) and cursor.run.detached_step != cursor.step_key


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
        "build_id": cursor.step_build,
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


# ----------------------------------------------------------------------------- handlers


def _handle_action(cursor: Cursor, step: ActionStep) -> bool:
    if _hands_off(cursor, step):
        return _spawn_detached(cursor, step)
    with _held(cursor):
        return _settle(cursor, step, attempts.run_action(cursor.as_attempt(), step))


def _handle_publish(cursor: Cursor, step: PublishStep) -> bool:
    with _held(cursor):
        return _settle(cursor, step, attempts.queue_message(cursor.as_attempt(), step))


def _spawn_detached(cursor: Cursor, step: ActionStep | RequestStep) -> bool:
    seconds = cursor.defn.limits.deadline_seconds
    with transaction.atomic():
        outcome = attempts.spawn_child(cursor.as_attempt(), deadline_seconds=seconds)
        return _settle(cursor, step, outcome)


def _handle_request(cursor: Cursor, step: RequestStep) -> bool:
    if _hands_off(cursor, step):
        return _spawn_detached(cursor, step)
    attempt = cursor.as_attempt()
    outcome = attempts.send_request(attempt, step)
    if not outcome.confirmed:
        return _settle(cursor, step, outcome)
    with _claimed(cursor):
        attempt.receipt.confirmed(outcome.saved)
        return _settle(cursor, step, outcome)


def _settle(cursor: Cursor, step: Any, outcome: StepOutcome) -> bool:
    """Write down how the attempt went. Return True if the cursor can continue."""
    cursor.step_build = outcome.build
    if outcome.status == StepStatus.RETRYING:
        _park_for_retry(cursor, outcome)
        return False
    details = {"http_status": outcome.http_status, "duration_ms": outcome.duration_ms}
    if outcome.failure is not None:
        return _step_failed(cursor, step, outcome.failure, **details)
    cursor.vars = {**cursor.vars, **outcome.saved}
    _succeed_step(cursor, step.next, **details)
    return True


def _park_for_retry(
    cursor: Cursor,
    outcome: StepOutcome | UndoOutcome,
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
            failure=outcome.failure,
            http_status=outcome.http_status,
            duration_ms=outcome.duration_ms,
            retry_delay_ms=int(outcome.delay_seconds * 1000),
            branch_key=branch_key,
        )
        _fenced(
            cursor,
            status=status,
            resume_at=resume_time(outcome.delay_seconds),
            step_attempt=cursor.attempt + 1,
            vars=cursor.vars,
        )
    cursor.attempt += 1


def _handle_decision(cursor: Cursor, step: DecisionStep) -> bool:
    cases = ((case.when, case.goto) for case in step.cases)
    try:
        chosen = steps.choose(cases, step.default, cursor.as_attempt().context())
    except steps.DecisionFailed as exc:
        return _step_failed(cursor, step, exc.failure, checks=exc.checks)
    _succeed_step(cursor, chosen.target, fuse=True, case=chosen.case, checks=chosen.checks)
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


def _signals_in_time(run: FlowRun, name: str, deadline: datetime | None) -> QuerySet[FlowSignal]:
    """The unused signals that count for a wait until ``deadline``. The time at which a signal was
    saved decides, not the time at which a worker gets to see it. Version 1 accepts late ones."""
    signals = FlowSignal.objects.filter(run=run, name=name, consumed_at__isnull=True)
    if deadline is not None and run.semantics_version >= versions.SAFE_UNDO:
        signals = signals.filter(received_at__lt=deadline)
    return signals


def _handle_await(cursor: Cursor, step: AwaitSignalStep) -> bool:
    run = cursor.run
    signal = _signals_in_time(run, step.signal, run.wait_deadline).order_by("pk").first()
    if signal is not None:
        with transaction.atomic():
            consumed = FlowSignal.objects.filter(pk=signal.pk, consumed_at__isnull=True).update(
                consumed_at=clock.now()
            )
            if consumed != 1:
                raise StaleClaim("signal already consumed")
            try:
                cursor.vars = steps.save(step.save, signal.payload, cursor.vars)
            except steps.StepFailed as exc:
                return _step_failed(
                    cursor, step, exc.failure, awaiting_signal="", wait_deadline=None
                )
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
        if _signals_in_time(run, step.signal, deadline).exists():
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
        value = resolve_path(ref, cursor.as_attempt().context()) if is_ref(ref) else ref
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
        cursor.step_build = ""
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
        cursor.step_key = row.step_key
        cursor.step_started = clock.now()
        outcome = _undo_once(cursor, row)
        cursor.step_build = outcome.build
        if outcome.status == StepStatus.RETRYING:
            _park_for_retry(
                cursor,
                outcome,
                kind=outcome.kind,
                status=RunStatus.COMPENSATING,
                branch_key=row.branch_key,
            )
            return
        if outcome.status != StepStatus.FAILED:
            _undo_done(cursor, row, outcome)
            continue
        with transaction.atomic():
            _record_undo(cursor, row, outcome)
            _end_run(cursor, RunStatus.COMPENSATION_FAILED, needs_attention=True)
        return


def _undo_once(cursor: Cursor, row: undo.Undo) -> UndoOutcome:
    def began(kind: str) -> datetime:
        return undo.began(cursor.run, row, kind) or cursor.step_started

    attempt = replace(
        cursor.as_attempt(), branch_key=row.branch_key, vars=_vars_before_undo(cursor, row)
    )
    answer = attempts.ask_before_undo(attempt, row, began=lambda: began(StepKind.CONFIRM))
    if answer is not None:
        return answer
    with _held(cursor) if row.by_action else nullcontext():
        return attempts.run_undo(attempt, row, began=lambda: began(StepKind.COMPENSATION))


def _undo_done(cursor: Cursor, row: undo.Undo, outcome: UndoOutcome) -> None:
    """Record what is settled about undoing a step. What comes next has all its attempts."""
    with _claimed(cursor) if outcome.confirmed else transaction.atomic():
        if outcome.confirmed:
            key = receipts.ReceiptKey(cursor.run.pk, row.branch_key, row.step_key, cursor.attempt)
            key.confirmed(outcome.saved)
        _record_undo(cursor, row, outcome)
        if outcome.starts_over:
            _fenced(cursor, step_attempt=1)
    if outcome.starts_over:
        cursor.attempt = 1


def _record_undo(cursor: Cursor, row: undo.Undo, outcome: UndoOutcome) -> None:
    _record(
        cursor,
        row.step_key,
        outcome.status,
        kind=outcome.kind,
        failure=outcome.failure,
        http_status=outcome.http_status,
        duration_ms=outcome.duration_ms,
        branch_key=row.branch_key,
    )


def _vars_before_undo(cursor: Cursor, row: undo.Undo) -> dict[str, Any]:
    """The variables of the branch of the step."""
    if not row.branch_key:
        return cursor.vars
    fork_step, _, name = row.branch_key.partition(":")
    branch = FlowBranchRun.objects.filter(run=cursor.run, step_key=fork_step, branch_key=name)
    found = branch.values_list("vars", flat=True).first()
    return cursor.vars if found is None else found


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
    """Runs of another runtime are never due here (AD-2)."""
    stale = now - timedelta(seconds=conf.get("STALE_CLAIM_SECONDS"))
    return Q(runtime=conf.POSTGRES_RUNTIME) & (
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
    """It need not ask for the runtime: only this runner writes rows for branches (AD-7)."""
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
