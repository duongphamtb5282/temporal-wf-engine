"""The nine activities of the Temporal runtime (AD-5, AD-6, AD-10, AD-35).

Each one binds the scope of the run, loads the run by its id and scope, and checks that the
workflow that calls it owns the run. Then it does one attempt with ``engine.attempts``, the code
that the Postgres runner uses too, and says how that went. Business failures are results. The errors
that leave an activity are ``NOT_OWNED`` and ``INVALID_CALL``, which are final,
``DATABASE_UNAVAILABLE``, which the workflow retries without a limit, and ``ACTIVITY_FAILED`` for
anything else. None of them says anything about the run, and neither does the log.

An effect in the database commits together with its receipt, while the run is held ``FOR SHARE``.
``finalize_run`` and ``resolve_step`` hold it ``FOR UPDATE``, so an attempt that comes too late
finds the run ended, or its receipt ``ABANDONED``, and changes nothing. A request is not one
transaction, so its worker checks each time that nobody else changed its receipt meanwhile.

They are synchronous. The worker runs them in threads that it reuses, so nothing of one call may
stay for the next: neither the scope nor a broken connection."""

import base64
import binascii
import functools
import logging
from collections.abc import Callable, Iterator
from contextlib import contextmanager, nullcontext
from dataclasses import asdict, replace
from datetime import datetime, timedelta
from typing import Any, TypeVar

from django.core.exceptions import ValidationError
from django.db import (
    IntegrityError,
    InterfaceError,
    OperationalError,
    close_old_connections,
    connection,
    transaction,
)
from django.db.models import Q
from temporalio import activity
from temporalio.exceptions import ApplicationError

from flow_common import clock, conf, tracing
from flow_common.errors import ErrorCategory, Failure
from flow_common.principal import Principal
from flow_common.principal import of_run as principal_of_run
from flow_core.domain.schema.definition import parse_definition
from flow_core.domain.semantics import trail as trails
from flow_core.execution import attempts, finalize
from flow_core.execution.attempts import Attempt, StepOutcome, UndoOutcome
from flow_core.execution.finalize import StaleClaim
from flow_core.execution.no_return import CancelledInTime
from flow_core.execution.receipts import ReceiptKey
from flow_core.execution.undo import Effect, Undo
from flow_core.models import (
    TERMINAL_RUN_STATUSES,
    FlowRun,
    FlowSignal,
    ReceiptState,
    RunStatus,
    RuntimeOutage,
    StepKind,
    StepReceipt,
)

from . import messages
from .messages import (
    Call,
    FinalizeCall,
    ResolveCall,
    SignalMessage,
    StepCall,
    StepFailure,
    StepResult,
    StepStatus,
    UndoCall,
    UndoResult,
    UndoStatus,
    WaitCall,
    WaitKind,
    WaitResult,
)

RUN_ABANDONED = Failure("RUN_ABANDONED", ErrorCategory.INTERNAL)
PRINCIPAL_REVOKED = Failure("PRINCIPAL_REVOKED", ErrorCategory.FORBIDDEN)
# Outages lengthen the limits of one run by this much at most, in all (AD-35).
MAX_EXTENSION = timedelta(hours=24)
# Undo does not act for anybody (AD-10).
NOBODY = Principal(kind="", id="")

_HOLD = (
    f"SELECT 1 FROM {FlowRun._meta.db_table}"
    " WHERE id = %s AND scope = %s AND runtime_run_id = %s"
    f" AND status NOT IN ({', '.join(['%s'] * len(TERMINAL_RUN_STATUSES))})"
    " FOR {mode}"
)

_VERSION = (
    f"SELECT xmin::text FROM {StepReceipt._meta.db_table}"
    " WHERE run_id = %s AND branch_key = %s AND step_key = %s AND kind = %s AND attempt = %s"
)

_Message = TypeVar("_Message", bound=Call)

logger = logging.getLogger(__name__)


class NotOwned(Exception):
    """The run has ended, is in another scope, or belongs to another workflow."""


class Abandoned(Exception):
    """``resolve_step`` gave this attempt up. Its worker must not act any more."""


class InvalidCall(Exception):
    """The workflow asked for something that can never be done. Trying again does not help."""


def _activity(function: Callable[[_Message], Any]) -> Callable[[_Message], Any]:
    @functools.wraps(function)
    def run(call: _Message) -> Any:
        _close_broken_connections()
        try:
            with _scope_bound(call.scope):
                return function(call)
        except NotOwned:
            raise ApplicationError(
                "The run is not this workflow's to work on.",
                type=messages.NOT_OWNED,
                non_retryable=True,
            ) from None
        except (OperationalError, InterfaceError):
            raise ApplicationError(
                "The database is not available.", type=messages.DATABASE_UNAVAILABLE
            ) from None
        except InvalidCall as exc:
            raise ApplicationError(
                str(exc), type=messages.INVALID_CALL, non_retryable=True
            ) from None
        except Exception as exc:  # noqa: BLE001 - its text may hold values of the run
            logger.warning(
                "Activity %s of run %s failed: %s",
                function.__name__,
                call.run_id,
                type(exc).__name__,
            )
            raise ApplicationError("The activity failed.", type=messages.ACTIVITY_FAILED) from None
        finally:
            _close_broken_connections()

    return activity.defn(name=function.__name__)(run)


def _scope_bound(scope: str):
    hook = conf.get_hook("SCOPE_CONTEXT")
    return nullcontext() if hook is None else hook(scope)


def _close_broken_connections() -> None:
    """What Django does around a request. Never inside a transaction that the caller opened."""
    if connection.in_atomic_block:
        return
    try:
        close_old_connections()
    except Exception as exc:  # noqa: BLE001 - the next call opens a new connection anyway
        logger.warning("Closing old connections failed: %s", type(exc).__name__)


# ---------------------------------------------------------------------------------- the run


def _run(call: Call) -> FlowRun:
    try:
        run = (
            FlowRun.objects.select_related("flow", "version")
            .filter(pk=call.run_id, scope=call.scope)
            .first()
        )
    except ValidationError:
        raise NotOwned from None
    if run is None or run.runtime_run_id != call.owner or run.status in TERMINAL_RUN_STATUSES:
        raise NotOwned
    return run


@contextmanager
def _holding(call: Call, *, exclusive: bool = False, receipt: ReceiptKey | None = None):
    """A transaction in which the run is open and this workflow's, and stays so. With a
    ``receipt``, that attempt must not have been given up either."""
    with transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute(
                _HOLD.format(mode="UPDATE" if exclusive else "SHARE"),
                [call.run_id, call.scope, call.owner, *TERMINAL_RUN_STATUSES],
            )
            if cursor.fetchone() is None:
                raise NotOwned
        if receipt is not None and _rows(receipt).filter(state=ReceiptState.ABANDONED).exists():
            raise Abandoned
        yield


def _rows(key: ReceiptKey):
    return StepReceipt.objects.filter(**asdict(key))


def _version(key: ReceiptKey) -> str | None:
    """Which version of the receipt is there. Postgres gives every version of a row its own
    ``xmin``, also one that changes nothing that can be seen."""
    with connection.cursor() as cursor:
        cursor.execute(_VERSION, [key.run_id, key.branch_key, key.step_key, key.kind, key.attempt])
        row = cursor.fetchone()
    return None if row is None else row[0]


class _AsLeft:
    """``owned`` of a request (AD-35, R10). Each time it holds the run, the receipt must be as
    this worker last saw or left it. If somebody else changed it, as ``resolve_step`` does, the
    attempt was given up, and a late answer must not overwrite what was settled."""

    def __init__(self, call: Call, key: ReceiptKey):
        self.call = call
        self.key = key
        self.version = _version(key)

    @contextmanager
    def __call__(self) -> Iterator[None]:
        with _holding(self.call, receipt=self.key):
            if _version(self.key) != self.version:
                raise Abandoned
            yield
            self.version = _version(self.key)


def _step(run: FlowRun, key: str) -> Any:
    step = parse_definition(run.version.definition).steps.get(key)
    if step is None:
        raise InvalidCall(f"The flow has no step {key}.")
    return step


def _attempt(run: FlowRun, call: StepCall, principal: Principal, receipt: bool) -> Attempt:
    attempt = Attempt(
        run=run,
        branch_key=call.branch,
        step_key=call.step,
        number=call.attempt,
        vars=call.vars,
        principal=principal,
        deadline_at=call.deadline_at,
        owned=lambda: nullcontext(),
    )
    key = attempt.receipt if receipt else None
    return replace(attempt, owned=lambda: _holding(call, receipt=key))


# ------------------------------------------------------------------------------------ results


def _failure(failure: Failure | None) -> StepFailure | None:
    if failure is None:
        return None
    return StepFailure(code=failure.code, category=failure.category.value)


def _failed(failure: Failure, **values: Any) -> StepResult:
    return StepResult(status=StepStatus.FAILED, failure=_failure(failure), **values)


def _result(outcome: StepOutcome) -> StepResult:
    if outcome.failure is None:
        status = StepStatus.SUCCEEDED
    else:
        status = StepStatus.FAILED if outcome.delay_seconds is None else StepStatus.RETRY
    return StepResult(
        status=status,
        saved=outcome.saved,
        failure=_failure(outcome.failure),
        http_status=outcome.http_status,
        duration_ms=outcome.duration_ms,
        delay_seconds=outcome.delay_seconds or 0.0,
        uncertain=outcome.uncertain,
        build=outcome.build,
    )


def _undo_result(outcome: UndoOutcome) -> UndoResult:
    status = UndoStatus.RETRY if outcome.delay_seconds is not None else outcome.status.value
    return UndoResult(
        kind=outcome.kind.value,
        status=status,
        saved=outcome.saved,
        failure=_failure(outcome.failure),
        http_status=outcome.http_status,
        duration_ms=outcome.duration_ms,
        delay_seconds=outcome.delay_seconds or 0.0,
        starts_over=outcome.starts_over,
        build=outcome.build,
    )


def _from_receipt(receipt: StepReceipt) -> StepResult:
    if receipt.state == ReceiptState.DONE:
        return StepResult(status=StepStatus.SUCCEEDED, saved=receipt.saved, build=receipt.build_id)
    return _failed(RUN_ABANDONED)


def _write_receipt(key: ReceiptKey, outcome: StepOutcome | UndoOutcome) -> None:
    StepReceipt.objects.create(
        **asdict(key), state=ReceiptState.DONE, saved=outcome.saved, build_id=outcome.build
    )


# ------------------------------------------------------------------------- the activities


@_activity
def begin_run(call: Call) -> None:
    """Take the run for the workflow that calls, unless another one has it (AD-4)."""
    with transaction.atomic():
        try:
            run = FlowRun.objects.select_for_update().filter(pk=call.run_id, scope=call.scope)
            run = run.first()
        except ValidationError:
            raise NotOwned from None
        if run is None or run.status in TERMINAL_RUN_STATUSES:
            raise NotOwned
        if run.runtime_run_id == call.owner:
            return
        if run.runtime_run_id:
            raise NotOwned
        status = RunStatus.RUNNING if run.status == RunStatus.PENDING else run.status
        FlowRun.objects.filter(pk=run.pk).update(
            runtime_run_id=call.owner, status=status, heartbeat_at=clock.now()
        )


def _in_database(
    call: StepCall, effect: Callable[[Attempt, Any, FlowRun], StepOutcome]
) -> StepResult:
    """An effect in the database, with its receipt, in one transaction (AD-5)."""
    run = _run(call)
    step = _step(run, call.step)
    attempt = _attempt(run, call, NOBODY, receipt=True)
    try:
        with attempt.owned():
            known = attempt.receipt.find()
            if known is not None:
                return _from_receipt(known)
            principal = principal_of_run(run)
            if principal is None:
                return _failed(PRINCIPAL_REVOKED)
            outcome = effect(replace(attempt, principal=principal), step, run)
            if outcome.failure is None:
                _write_receipt(attempt.receipt, outcome)
            return _result(outcome)
    except CancelledInTime:
        return StepResult(status=StepStatus.CANCELLED)
    except Abandoned:
        return _failed(RUN_ABANDONED)
    except (IntegrityError, StaleClaim):
        # Another worker did the same attempt at the same time, and was first.
        known = attempt.receipt.find()
        if known is None:
            raise
        return _from_receipt(known)


@_activity
def run_action(call: StepCall) -> StepResult:
    return _in_database(call, lambda attempt, step, run: attempts.run_action(attempt, step))


@_activity
def queue_message(call: StepCall) -> StepResult:
    return _in_database(call, lambda attempt, step, run: attempts.queue_message(attempt, step))


@_activity
def spawn_child(call: StepCall) -> StepResult:
    def spawn(attempt: Attempt, step: Any, run: FlowRun) -> StepOutcome:
        seconds = parse_definition(run.version.definition).limits.deadline_seconds
        return attempts.spawn_child(attempt, deadline_seconds=seconds)

    return _in_database(call, spawn)


@_activity
def send_request(call: StepCall) -> StepResult:
    """The receipts of the request are written as it is sent (AD-35). A request that was
    answered is not sent again, and one that cannot be repeated is not sent twice."""
    run = _run(call)
    step = _step(run, call.step)
    attempt = _attempt(run, call, NOBODY, receipt=True)
    # Before ``send_request`` reads the receipt: a change after this is somebody else's.
    attempt = replace(attempt, owned=_AsLeft(call, attempt.receipt))
    known = attempt.receipt.find()
    if known is not None and known.state in (ReceiptState.DONE, ReceiptState.ABANDONED):
        return _from_receipt(known)
    principal = principal_of_run(run)
    if principal is None:
        return _failed(PRINCIPAL_REVOKED)
    attempt = replace(attempt, principal=principal)
    try:
        outcome = attempts.send_request(attempt, step)
        if outcome.confirmed:
            with attempt.owned():
                attempt.receipt.confirmed(outcome.saved)
    except CancelledInTime:
        return StepResult(status=StepStatus.CANCELLED)
    except Abandoned:
        return _failed(RUN_ABANDONED)
    return _result(outcome)


@_activity
def run_compensation(call: UndoCall) -> UndoResult:
    """One question, or one undo (AD-9, AD-33). An action that undoes a step commits a
    receipt of kind ``COMPENSATION`` with its effect, so it is done once."""
    run = _run(call)
    step = _step(run, call.step)
    attempt = _attempt(run, call, NOBODY, receipt=False)
    undo = Undo(Effect(call.branch, call.step, call.saved, call.uncertain), step)
    asked = attempts.ask_before_undo(attempt, undo, began=_since(call.confirm_began_at))
    if asked is not None:
        if asked.confirmed:
            with attempt.owned():
                attempt.receipt.confirmed(asked.saved)
        return _undo_result(asked)
    began = _since(call.undo_began_at)
    if not undo.by_action:
        return _undo_result(attempts.run_undo(attempt, undo, began=began))
    key = replace(attempt.receipt, kind=StepKind.COMPENSATION)
    try:
        with _holding(call, receipt=key):
            known = key.find()
            if known is not None:
                return _undone(known)
            outcome = attempts.run_undo(attempt, undo, began=began)
            if outcome.failure is None:
                _write_receipt(key, outcome)
            return _undo_result(outcome)
    except Abandoned:
        return _undone(key.find())
    except IntegrityError:
        known = key.find()
        if known is None:
            raise
        return _undone(known)


def _undone(receipt: StepReceipt) -> UndoResult:
    """What ``run_undo`` gave when it wrote this receipt, or that the attempt was given up."""
    kind = StepKind.COMPENSATION.value
    if receipt.state == ReceiptState.DONE:
        return UndoResult(
            kind=kind, status=UndoStatus.SUCCEEDED, starts_over=True, build=receipt.build_id
        )
    return UndoResult(kind=kind, status=UndoStatus.FAILED, failure=_failure(RUN_ABANDONED))


def _since(began: datetime | None) -> Callable[[], datetime]:
    return lambda: began or clock.now()


@_activity
def resolve_step(call: ResolveCall) -> StepResult:
    """Settle an attempt whose worker was lost for good (AD-6). Its saved result if it has one;
    if a request may have been sent, that it is uncertain; otherwise it is given up, and its
    worker, if it is still there, can do nothing any more."""
    run = _run(call)
    if call.kind not in (StepKind.FORWARD, StepKind.COMPENSATION):
        raise InvalidCall(f"{call.kind} cannot be resolved.")
    key = ReceiptKey(run.pk, call.branch, call.step, call.attempt, call.kind)
    with _holding(call, exclusive=True):
        known = key.find()
        if known is not None and known.state == ReceiptState.DONE:
            return _from_receipt(known)
        if known is not None and known.state in (ReceiptState.SENT, ReceiptState.UNKNOWN):
            _rows(key).update(state=ReceiptState.UNKNOWN)
            unknown = Failure(attempts.OUTCOME_UNKNOWN, ErrorCategory.UNAVAILABLE)
            return _failed(unknown, uncertain=True, build=known.build_id)
        if known is None:
            StepReceipt.objects.create(**asdict(key), state=ReceiptState.ABANDONED)
        else:
            _rows(key).update(state=ReceiptState.ABANDONED)
        return _failed(RUN_ABANDONED)


@_activity
def check_wait(call: WaitCall) -> WaitResult:
    """Asked before a time limit counts as reached (AD-35): a cancel wins, then a signal that
    was saved in time; a join or the run deadline is extended by the outages of its runtime."""
    run = _run(call)
    if run.cancel_requested:
        return WaitResult(cancelled=True)
    if call.kind == WaitKind.SIGNAL:
        signal = (
            FlowSignal.objects.filter(
                run=run, name=call.signal, consumed_at__isnull=True, received_at__lt=call.until
            )
            .exclude(pk__in=call.seen_signals)
            .order_by("pk")
            .first()
        )
        if signal is None:
            return WaitResult()
        return WaitResult(
            signal=SignalMessage(
                id=signal.pk,
                name=signal.name,
                payload=signal.payload,
                received_at=signal.received_at,
            )
        )
    extension = _extension(run.runtime, call)
    return WaitResult(until=call.until + extension) if extension else WaitResult()


def _extension(runtime: str, call: WaitCall) -> timedelta:
    """The outage time between ``since`` and ``until`` that this limit has not been given yet,
    and no more than what is left of 24 hours for the whole run."""
    now = clock.now()
    outages = RuntimeOutage.objects.filter(runtime=runtime, started_at__lt=call.until).filter(
        Q(ended_at__isnull=True) | Q(ended_at__gt=call.since)
    )
    lost = timedelta()
    for started, ended in outages.values_list("started_at", "ended_at"):
        lost += max(min(ended or now, call.until) - max(started, call.since), timedelta())
    new = lost - timedelta(seconds=call.credited_seconds)
    left = MAX_EXTENSION - timedelta(seconds=call.extended_seconds)
    return max(min(new, left), timedelta())


@_activity
def finalize_run(call: FinalizeCall) -> None:
    """End the run with its trail, once (AD-7). A repeat after the commit changes nothing. The
    event and the spans leave after the commit."""
    if call.status not in TERMINAL_RUN_STATUSES:
        raise InvalidCall(f"{call.status} is not a final status.")
    try:
        given = trails.decode(base64.b64decode(call.trail, validate=True))
    except (binascii.Error, trails.TrailError):
        raise InvalidCall("The trail cannot be read.") from None
    with transaction.atomic():
        try:
            found = FlowRun.objects.select_for_update(of=("self",)).select_related(
                "flow", "version"
            )
            run = found.filter(pk=call.run_id, scope=call.scope).first()
        except ValidationError:
            raise NotOwned from None
        if run is None or run.runtime_run_id != call.owner:
            raise NotOwned
        if run.status in TERMINAL_RUN_STATUSES:
            # Ended before, and maybe the worker died before the event left. A run that another
            # end took, such as the reconciler, has told the host itself.
            if run.status == call.status:
                finalize.announce(run, functools.partial(_export_steps, run, given))
            return
        for signal in call.consumed_signals:
            FlowSignal.objects.filter(run=run, pk=signal.id, consumed_at__isnull=True).update(
                consumed_at=signal.at
            )
        StepReceipt.objects.filter(run=run).delete()
        failure = call.failure
        finalize.end_run(
            run,
            run.claim_epoch,
            call.status,
            trail=given,
            export_steps=functools.partial(_export_steps, run, given),
            outcome=call.outcome,
            output=call.output,
            error_code=failure.code if failure else "",
            error_category=failure.category if failure else "",
            failed_step=call.failed_step,
            needs_attention=call.needs_attention,
        )


def _export_steps(run: FlowRun, given: trails.Trail) -> None:
    if conf.get_hook("TRACE_EXPORTER") is None:
        return
    for step in given.steps:
        _export_span(run, step)


def _export_span(run: FlowRun, step: trails.Step) -> None:
    transaction.on_commit(
        functools.partial(
            tracing.export_step,
            trace_id=run.trace_id,
            span=tracing.span_id(run.pk, step.branch, step.step, step.kind, step.attempt),
            parent_span=tracing.run_span_id(run.pk),
            flow=run.flow.slug,
            version=run.version.number,
            step_key=step.step,
            kind=step.kind,
            attempt=step.attempt,
            status=step.status,
            error_code=step.error_code,
            http_status=step.http_status,
            started_at=run.created_at + timedelta(milliseconds=step.at_ms),
            duration_ms=step.duration_ms,
        )
    )


ALL = (
    begin_run,
    run_action,
    send_request,
    queue_message,
    spawn_child,
    finalize_run,
    run_compensation,
    resolve_step,
    check_wait,
)
