"""One attempt of one step, the same on every runtime.

Each function does what the step is for and says how that went. None of them writes a step row,
moves a run or parks it: how progress is remembered is the business of the runtime.

The functions differ in who opens the transaction:

- ``run_action``, ``queue_message`` and ``spawn_child`` have their effect in the database. Call
  them in a transaction in which the caller has the run (``Attempt.owned``), and write down in the
  same one that the step was done. So does ``run_undo`` if an action does it (``Undo.by_action``).
- ``send_request``, ``ask_before_undo`` and any other ``run_undo`` call a service. Never call them
  in a transaction: what they commit before the call must stay if the worker dies.

A ``no_return`` step of a cancelled run raises ``no_return.CancelledInTime``, so that the
transaction is rolled back. Catch it outside of the transaction."""

import logging
import time
from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from typing import Any

from django.db import IntegrityError, transaction
from pydantic import BaseModel, ValidationError

from flow_common import clock, conf, tracing
from flow_common.errors import ACTION_CRASHED, ActionError, ErrorCategory, Failure
from flow_common.principal import Principal
from flow_integrations import registry
from flow_integrations.http.request_step import RequestResult, execute_request
from flow_integrations.http.retry import Outcome, decide_retry, decide_undo_retry, resume_time
from flow_integrations.registry import ActionContext

from ..domain.schema.definition import (
    ActionCompensation,
    ActionStep,
    PublishStep,
    RequestCompensation,
    RequestStep,
    has_default_retry,
)
from ..domain.semantics import effects, steps, versions
from ..domain.semantics.paths import ReferenceMissing, resolve_structure
from ..models import FlowOutbox, FlowRun, ReceiptState, StepKind, StepStatus
from . import confirm, no_return
from .delivery import Message, hand_over
from .finalize import StaleClaim
from .receipts import ReceiptKey
from .undo import Undo, has_worked, may_work_later

logger = logging.getLogger(__name__)

OUTCOME_UNKNOWN = "REQUEST_OUTCOME_UNKNOWN"
# An undo does not end with the deadline of the run. The timeout of the request limits it.
UNDO_SECONDS = 3600.0


class SaveFailed(Exception):
    """The answer has no such field. Raised inside the savepoint of an action to roll it back."""

    def __init__(self, failure: Failure):
        super().__init__(failure.code)
        self.failure = failure


class ActionTimeout(Exception):
    """An action ran longer than it declared. Raised inside its savepoint to roll it back."""


@dataclass(frozen=True)
class Attempt:
    """Which attempt this is, and what it may know."""

    run: FlowRun
    # ``fork:branch``, or empty on the main path.
    branch_key: str
    step_key: str
    number: int
    vars: dict[str, Any]
    principal: Principal
    # When the run must be done. A runtime may have moved it.
    deadline_at: datetime
    # Opens a transaction, or joins the open one, in which the caller certainly has the run and
    # nobody can take it. Raises ``StaleClaim`` or an error of the runtime if it does not.
    owned: Callable[[], AbstractContextManager[None]]

    @property
    def receipt(self) -> ReceiptKey:
        return ReceiptKey(self.run.pk, self.branch_key, self.step_key, self.number)

    @property
    def safe_undo(self) -> bool:
        return self.run.semantics_version >= versions.SAFE_UNDO

    def context(self) -> dict[str, Any]:
        return {"input": self.run.input, "vars": self.vars}

    def seconds_remaining(self) -> float:
        return max((self.deadline_at - clock.now()).total_seconds(), 0.0)

    def idempotency_key(self, suffix: str = "") -> str:
        parts = [str(self.run.pk), self.branch_key, self.step_key]
        if suffix:
            parts.append(suffix)
        return ":".join(parts)

    def span_id(self) -> str:
        return tracing.span_id(
            self.run.pk, self.branch_key, self.step_key, StepKind.FORWARD, self.number
        )

    def traceparent(self) -> str:
        return tracing.format_traceparent(self.run.trace_id, self.span_id())


@dataclass(frozen=True)
class StepOutcome:
    """How one attempt of a step went."""

    # Only what the step adds to the variables.
    saved: dict[str, Any] = field(default_factory=dict)
    failure: Failure | None = None
    http_status: int | None = None
    duration_ms: int = 0
    # Set if the step is to be tried again, after this time. That is before the deadline.
    delay_seconds: float | None = None
    # It may have taken effect although it failed. If it is to be tried again, this is about this
    # attempt only; if it failed for good, about all of them.
    uncertain: bool = False
    # ``confirm`` found the result. Call ``attempt.receipt.confirmed(saved)`` in the transaction
    # that records the success of the step.
    confirmed: bool = False
    # The build that did the work, if the step has an effect.
    build: str = ""

    @property
    def status(self) -> StepStatus:
        if self.failure is None:
            return StepStatus.SUCCEEDED
        return StepStatus.FAILED if self.delay_seconds is None else StepStatus.RETRYING


@dataclass(frozen=True)
class UndoOutcome:
    """How one question before an undo, or one undo, went."""

    # COMPENSATION, or CONFIRM for a question.
    kind: StepKind
    # SKIPPED if there was nothing to undo.
    status: StepStatus
    # What the step gave, if a question found out.
    saved: dict[str, Any] = field(default_factory=dict)
    failure: Failure | None = None
    http_status: int | None = None
    duration_ms: int = 0
    delay_seconds: float | None = None
    # Whether the next attempt counts from 1 again.
    starts_over: bool = False
    build: str = ""

    @property
    def confirmed(self) -> bool:
        """The step did take effect, and is still to be undone. Settle its receipt as after
        ``StepOutcome.confirmed``."""
        return self.kind == StepKind.CONFIRM and self.status == StepStatus.SUCCEEDED


# --------------------------------------------------------------------- effects in the database


def run_action(attempt: Attempt, step: ActionStep) -> StepOutcome:
    """A failure has rolled the action back, and the transaction of the caller can go on. Before
    version 2 an action whose result cannot be saved stays."""
    build = conf.build_id()
    call = _prepare(attempt, step, attempt.context())
    if isinstance(call, Failure):
        return StepOutcome(failure=call, build=build)
    if step.no_return:
        no_return.enter(attempt.run)
    saved, failure = _call_action(attempt, *call, save=step.save)
    return StepOutcome(saved=saved, failure=failure, build=build)


def queue_message(attempt: Attempt, step: PublishStep) -> StepOutcome:
    """Nothing leaves the process here. Raises ``StaleClaim`` if the message is there already, so a
    caller that may repeat an attempt looks for its receipt first."""
    build = conf.build_id()
    context = attempt.context()
    try:
        key = resolve_structure(step.key, context) if step.key else ""
        payload = resolve_structure(step.payload, context)
        headers = resolve_structure(step.headers, context)
    except ReferenceMissing:
        failure = Failure("REFERENCE_MISSING", ErrorCategory.VALIDATION)
        return StepOutcome(failure=failure, build=build)
    run = attempt.run
    if step.no_return:
        no_return.enter(run)
    try:
        with transaction.atomic():
            FlowOutbox.objects.create(
                run=run,
                branch_key=attempt.branch_key,
                step_key=attempt.step_key,
                scope=run.scope,
                topic=step.topic,
                key="" if key is None else str(key),
                payload=steps.json_value(payload),
                headers={
                    **{str(name): str(value) for name, value in headers.items()},
                    "traceparent": attempt.traceparent(),
                    "x-flow": run.flow.slug,
                    "x-run-id": str(run.pk),
                    "x-step": attempt.step_key,
                },
                next_attempt_at=clock.now(),
            )
    except IntegrityError as exc:
        raise StaleClaim("message already queued") from exc
    return StepOutcome(build=build)


def spawn_child(attempt: Attempt, *, deadline_seconds: int) -> StepOutcome:
    """Start the step as an independent run, unless that has been done before."""
    parent = attempt.run
    child = FlowRun(
        flow_id=parent.flow_id,
        version_id=parent.version_id,
        semantics_version=parent.semantics_version,
        scope=parent.scope,
        runtime=parent.runtime,
        current_step=attempt.step_key,
        input=parent.input,
        vars=attempt.vars,
        idempotency_key=f"detach:{attempt.idempotency_key()}",
        input_hash=parent.input_hash,
        trace_id=parent.trace_id,
        requested_by_kind=parent.requested_by_kind,
        requested_by_id=parent.requested_by_id,
        principal_permissions=parent.principal_permissions,
        trigger_kind="DETACHED",
        parent_run=parent,
        detached_step=attempt.step_key,
        deadline_at=clock.now() + timedelta(seconds=deadline_seconds),
    )
    try:
        with transaction.atomic():
            child.save(force_insert=True)
    except IntegrityError:
        return StepOutcome()
    hand_over(Message.START, child)
    return StepOutcome()


def _prepare(
    attempt: Attempt,
    spec: ActionStep | ActionCompensation,
    context: dict[str, Any],
    *,
    asks_permission: bool = True,
) -> tuple[registry.ActionSpec, dict[str, Any]] | Failure:
    """The action and its input. An undo does not ask for the permission."""
    action = registry.get_action(spec.action)
    if action is None:
        return Failure("ACTION_NOT_REGISTERED", ErrorCategory.INTERNAL)
    if asks_permission and not attempt.principal.has(action.permission):
        return Failure("ACTION_FORBIDDEN", ErrorCategory.FORBIDDEN)
    try:
        return action, resolve_structure(spec.with_, context)
    except ReferenceMissing:
        return Failure("REFERENCE_MISSING", ErrorCategory.VALIDATION)


def _call_action(
    attempt: Attempt,
    action: registry.ActionSpec,
    values: dict[str, Any],
    *,
    suffix: str = "",
    save: dict[str, str] | None = None,
) -> tuple[dict[str, Any], Failure | None]:
    """Run an action in a savepoint, so that a failure rolls back its own writes, and give what
    ``save`` takes from its result."""
    try:
        argument = action.input.model_validate(values)
    except ValidationError:
        return {}, Failure("ACTION_INPUT_INVALID", ErrorCategory.VALIDATION)
    context = ActionContext(
        run_pk=str(attempt.run.pk),
        step_key=attempt.step_key,
        branch_key=attempt.branch_key,
        scope=attempt.run.scope,
        principal=attempt.principal,
        idempotency_key=attempt.idempotency_key(suffix),
        trace_id=attempt.run.trace_id,
        seconds_remaining=attempt.seconds_remaining(),
        span_id=attempt.span_id(),
    )
    try:
        with transaction.atomic():
            started = time.monotonic()
            raw = action.func(context, argument)
            if time.monotonic() - started > action.timeout_seconds:
                raise ActionTimeout(action.name)
            output = _dump_output(action, raw)
            if attempt.safe_undo:
                return _save(save, output), None
        return _save(save, output), None
    except SaveFailed as exc:
        return {}, exc.failure
    except ActionTimeout:
        return {}, Failure("ACTION_TIMEOUT", ErrorCategory.UNAVAILABLE)
    except ActionError as exc:
        return {}, Failure(exc.code, exc.category)
    except ValidationError:
        return {}, Failure("ACTION_OUTPUT_INVALID", ErrorCategory.INTERNAL)
    except Exception:  # noqa: BLE001 - host action code is untrusted at this boundary
        logger.exception("Action %s crashed", action.name)
        return {}, Failure(ACTION_CRASHED, ErrorCategory.INTERNAL)


def _dump_output(action: registry.ActionSpec, raw: Any) -> dict[str, Any]:
    if isinstance(raw, BaseModel):
        return raw.model_dump(mode="json")
    if raw is None:
        return {}
    return action.output.model_validate(raw).model_dump(mode="json")


def _save(refs: dict[str, str] | None, response: Any) -> dict[str, Any]:
    if not refs:
        return {}
    try:
        return steps.save(refs, response, {})
    except steps.StepFailed as exc:
        raise SaveFailed(exc.failure) from exc


# ---------------------------------------------------------------------------------- a request


def send_request(attempt: Attempt, step: RequestStep) -> StepOutcome:
    """Send the request, unless its receipt says that it was answered, or that it may have been
    done and must not be repeated. Raises ``CancelledInTime`` before a ``no_return`` step."""
    build = conf.build_id() if effects.has_effect(step) else ""
    receipt = _receipt(attempt, step)
    known = receipt.find() if receipt is not None else None
    if known is not None and known.state != ReceiptState.VOID:
        # That worker did the work, unless this one sends the request again.
        build = known.build_id or conf.UNKNOWN_BUILD
        if known.state == ReceiptState.DONE:
            return StepOutcome(saved=known.saved, build=build)
        if not effects.repeatable(step.method, step.idempotent):
            with attempt.owned():
                receipt.failed(known, had_no_effect=False)
            unknown = Failure(OUTCOME_UNKNOWN, ErrorCategory.UNAVAILABLE)
            lost = StepOutcome(failure=unknown, uncertain=True, build=build)
            return _give_up(attempt, step, lost)

    def before_send() -> None:
        nonlocal build
        if receipt is None:
            return
        with attempt.owned():
            cancelled = step.no_return and no_return.was_cancelled(attempt.run)
            if not cancelled:
                build = conf.build_id()
                receipt.sending(known, build_id=build)
        if cancelled:
            raise no_return.CancelledInTime

    result = execute_request(
        step,
        context=attempt.context(),
        scope=attempt.run.scope,
        idempotency_key=attempt.idempotency_key(),
        seconds_remaining=attempt.seconds_remaining(),
        attempt=attempt.number,
        max_attempts=step.retry.max_attempts,
        traceparent=attempt.traceparent(),
        before_send=before_send,
    )
    saved: dict[str, Any] = {}
    failure = result.failure
    if result.ok:
        try:
            saved = _save(step.save, result.response)
        except SaveFailed as exc:
            failure = exc.failure
    uncertain = False
    if receipt is not None:
        with attempt.owned():
            if failure is None:
                receipt.succeeded(saved)
            else:
                uncertain = receipt.failed(
                    known,
                    had_no_effect=effects.had_no_effect(
                        sent=result.sent, status=result.http_status
                    ),
                )
    outcome = StepOutcome(
        saved=saved,
        failure=failure,
        http_status=result.http_status,
        # Not told for an answer that cannot be saved, as ever.
        duration_ms=0 if result.ok and failure is not None else result.duration_ms,
        delay_seconds=None if failure is None else _retry_delay(attempt, step, result),
        uncertain=uncertain,
        build=build,
    )
    return _give_up(attempt, step, outcome) if outcome.status == StepStatus.FAILED else outcome


def _receipt(attempt: Attempt, step: RequestStep) -> ReceiptKey | None:
    """Where this attempt is written down, if it has to be."""
    if not attempt.safe_undo or not effects.changes_something(step.method):
        return None
    return attempt.receipt


def _retry_delay(attempt: Attempt, step: RequestStep, result: RequestResult) -> float | None:
    if result.outcome is None:
        return None
    decision = decide_retry(
        step.retry,
        attempt=attempt.number,
        outcome=result.outcome,
        method=step.method or "POST",
        idempotent=step.idempotent,
    )
    if not decision.retry or resume_time(decision.delay_seconds) >= attempt.deadline_at:
        return None
    return decision.delay_seconds


def _give_up(attempt: Attempt, step: RequestStep, failed: StepOutcome) -> StepOutcome:
    """The step has no attempts left. If the service knows its result, it succeeds after all.

    If the worker dies while it asks, the next one no longer knows the failure and reports
    ``REQUEST_OUTCOME_UNKNOWN`` for a request that cannot be sent again."""
    receipt = _receipt(attempt, step)
    if receipt is None:
        return failed
    if not failed.uncertain and attempt.number > 1:
        failed = replace(failed, uncertain=receipt.is_uncertain())
    if not failed.uncertain:
        return failed
    answer = confirm.ask(
        attempt.run,
        step,
        context=attempt.context(),
        idempotency_key=attempt.idempotency_key("confirm"),
        seconds_remaining=attempt.seconds_remaining(),
        traceparent=attempt.traceparent(),
    )
    if answer is None:
        return failed
    asked = (attempt.run.pk, attempt.step_key, failed.failure.code)
    if answer.saved is None:
        logger.info(
            "Run %s, step %s failed with %s; confirm did not find a result (%s)",
            *asked,
            answer.failure.code,
        )
        return failed
    logger.info("Run %s, step %s failed with %s; confirm found its result", *asked)
    return StepOutcome(
        saved=answer.saved,
        http_status=answer.result.http_status,
        duration_ms=failed.duration_ms + answer.result.duration_ms,
        confirmed=True,
        build=failed.build,
    )


# -------------------------------------------------------------------------- one round of undo

# When the first attempt to ask, or to undo, began: now, if this is the first. It is only called
# if the answer matters, because a runtime may have to look it up.
Began = Callable[[], datetime]


def ask_before_undo(attempt: Attempt, undo: Undo, *, began: Began) -> UndoOutcome | None:
    """Ask the service whether an uncertain step took effect. None means: go on with
    ``run_undo`` now. Anything else is all that this round does.

    ``attempt`` has the variables of the branch of the step."""
    if not undo.effect.uncertain:
        return None
    answer = confirm.ask(
        attempt.run,
        undo.step,
        context=_undo_context(attempt, undo),
        idempotency_key=attempt.idempotency_key("confirm"),
        seconds_remaining=UNDO_SECONDS,
    )
    if answer is None:
        return None
    result = answer.result
    if answer.saved is not None:
        return UndoOutcome(
            kind=StepKind.CONFIRM,
            status=StepStatus.SUCCEEDED,
            saved=answer.saved,
            http_status=result.http_status,
            duration_ms=result.duration_ms,
            # An undo that did not wait for the answer has used some of its attempts already.
            starts_over=undo.needs_the_result,
        )
    if not undo.needs_the_result:
        return None
    if answer.absent:
        return UndoOutcome(
            kind=StepKind.COMPENSATION,
            status=StepStatus.SKIPPED,
            http_status=result.http_status,
            duration_ms=result.duration_ms,
            starts_over=True,
            build=conf.build_id(),
        )
    return _undo_failed(attempt, undo, StepKind.CONFIRM, answer.failure, result, began)


def run_undo(attempt: Attempt, undo: Undo, *, began: Began) -> UndoOutcome:
    """Undo a step once. ``attempt`` has the variables of the branch of the step."""
    compensation = undo.step.compensate
    if undo.by_action:
        failure, result = _undo_by_action(attempt, undo, compensation)
    else:
        failure, result = _undo_by_request(attempt, undo, compensation)
    if failure is not None:
        return _undo_failed(attempt, undo, StepKind.COMPENSATION, failure, result, began)
    return UndoOutcome(
        kind=StepKind.COMPENSATION,
        status=StepStatus.SUCCEEDED,
        http_status=result.http_status,
        duration_ms=result.duration_ms,
        starts_over=True,
        build=conf.build_id(),
    )


def _undo_context(attempt: Attempt, undo: Undo) -> dict[str, Any]:
    return {"input": attempt.run.input, "vars": {**attempt.vars, **undo.effect.saved}}


def _undo_by_request(
    attempt: Attempt, undo: Undo, compensation: RequestCompensation
) -> tuple[Failure | None, RequestResult]:
    result = execute_request(
        compensation,
        context=_undo_context(attempt, undo),
        scope=attempt.run.scope,
        idempotency_key=attempt.idempotency_key("compensate"),
        seconds_remaining=UNDO_SECONDS,
        attempt=attempt.number,
        max_attempts=compensation.retry.max_attempts,
    )
    worked = has_worked(compensation, result) if attempt.safe_undo else result.ok
    return None if worked else result.failure, result


def _undo_by_action(
    attempt: Attempt, undo: Undo, compensation: ActionCompensation
) -> tuple[Failure | None, RequestResult]:
    call = _prepare(attempt, compensation, _undo_context(attempt, undo), asks_permission=False)
    if isinstance(call, Failure):
        return call, RequestResult(ok=False)
    # An action that undoes a step has never been told the branch of the step.
    _, failure = _call_action(replace(attempt, branch_key=""), *call, suffix="compensate")
    if failure is None:
        return None, RequestResult(ok=True)
    outcome = Outcome(kind="response", category=failure.category)
    return failure, RequestResult(ok=False, outcome=outcome)


def _undo_failed(
    attempt: Attempt,
    undo: Undo,
    kind: StepKind,
    failure: Failure,
    result: RequestResult,
    began: Began,
) -> UndoOutcome:
    delay = _undo_delay(attempt, undo, failure, result, began)
    return UndoOutcome(
        kind=kind,
        status=StepStatus.FAILED if delay is None else StepStatus.RETRYING,
        failure=failure,
        http_status=result.http_status,
        duration_ms=result.duration_ms,
        delay_seconds=delay,
        build=conf.build_id() if kind == StepKind.COMPENSATION else "",
    )


def _undo_delay(
    attempt: Attempt, undo: Undo, failure: Failure, result: RequestResult, began: Began
) -> float | None:
    """When to try again, or None to give up."""
    later = attempt.safe_undo and may_work_later(failure, result.http_status)
    outcome = result.outcome
    if outcome is None:
        if not later:
            return None
        outcome = Outcome(kind="response", status=result.http_status, category=failure.category)
    compensation = undo.step.compensate
    method = getattr(compensation, "method", None) or "POST"
    if not attempt.safe_undo:
        decision = decide_retry(
            compensation.retry,
            attempt=attempt.number,
            outcome=outcome,
            method=method,
            idempotent=True,
        )
    elif not later and has_default_retry(compensation):
        return None
    else:
        decision = decide_undo_retry(
            compensation.retry,
            attempt=attempt.number,
            outcome=outcome,
            method=method,
            unavailable=later,
            since=began(),
        )
    return decision.delay_seconds if decision.retry else None
