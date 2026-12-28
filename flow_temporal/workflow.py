"""The one workflow that runs every flow (AD-3).

It reads the published definition and does what the Postgres runner does: the rules are in
``flow_core.domain.semantics``, and steps with an effect are activities. Nothing here may use the clock,
``random``, settings or Django. The order of its commands is part of every stored history, so a
change of that order needs ``workflow.patched`` (AD-13).

Asyncio tasks are never cancelled. A wait ends because something it looks at has changed, and a
started activity is always awaited, so no effect goes unnoticed."""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, TypeVar

from temporalio import workflow
from temporalio.common import Priority, RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError

# Shared by all runs instead of loaded again for each of them, which is slow. ``test_semantics``
# and ``test_temporal_workflow`` check that they are pure.
with workflow.unsafe.imports_passed_through():
    from flow_common.errors import ErrorCategory, Failure
    from flow_core.domain.schema.definition import (
        ActionCompensation,
        ActionStep,
        AwaitSignalStep,
        BranchEndStep,
        ComputeStep,
        DecisionStep,
        DelayStep,
        EndStep,
        ForEachStep,
        ParallelStep,
        PublishStep,
        RequestStep,
        parse_definition,
    )
    from flow_core.domain.semantics import forks, steps, trail, versions
    from flow_core.domain.semantics.forks import BranchOutcome
    from flow_core.domain.semantics.joins import JoinCounts, evaluate_join
    from flow_core.domain.semantics.paths import MISSING, is_ref, resolve_path
    from flow_core.domain.semantics.steps import StepFailed
    from flow_core.domain.semantics.trail import safe_code

    from . import calls, messages, sizes
    from .messages import (
        Call,
        FinalizeCall,
        OpenStepMessage,
        ResolveCall,
        RunInput,
        RunStateMessage,
        SignalMessage,
        StepCall,
        StepResult,
        StepStatus,
        UndoCall,
        UndoResult,
        UndoStatus,
        WaitCall,
        WaitKind,
        WaitResult,
    )
    from .state import (
        COMPENSATION,
        CONFIRM,
        AttemptStatus,
        BranchState,
        BranchStatus,
        Effect,
        Limit,
        Place,
        Position,
        RunEnd,
        RunProgress,
        SignalWait,
        Undoing,
        as_message,
    )

RUN_CANCELLED = Failure("RUN_CANCELLED", ErrorCategory.CONFLICT)
DEADLINE_EXCEEDED = Failure("RUN_DEADLINE_EXCEEDED", ErrorCategory.UNAVAILABLE)
SIGNAL_TIMEOUT = Failure("SIGNAL_TIMEOUT", ErrorCategory.UNAVAILABLE)
JOIN_TIMEOUT = Failure(forks.JOIN_TIMEOUT, ErrorCategory.UNAVAILABLE)
RUN_ABANDONED = Failure("RUN_ABANDONED", ErrorCategory.INTERNAL)
# Ends the run without a look at ``on_error``: no other step could do better.
PRINCIPAL_REVOKED = "PRINCIPAL_REVOKED"

SHORT = timedelta(seconds=10)
# Of activities that only read or settle something: they can wait for the database as long as
# it takes.
FOREVER = RetryPolicy(
    maximum_interval=timedelta(seconds=60), non_retryable_error_types=[messages.NOT_OWNED]
)
# Of activities with an effect. Temporal counts all tries together, so waiting for the database
# must not use them up: see ``_perform``.
SIX_LOSSES = RetryPolicy(
    maximum_attempts=6,
    non_retryable_error_types=[messages.NOT_OWNED, messages.DATABASE_UNAVAILABLE],
)
MAX_DATABASE_PAUSE_SECONDS = 60

Answer = TypeVar("Answer")
Step = ActionStep | RequestStep | PublishStep


class _Failed(Exception):
    """The main path or a branch cannot go on."""

    def __init__(self, failure: Failure):
        super().__init__(failure.code)
        self.failure = failure


class _Stopped(Exception):
    """The branch is not needed any more."""


class _RunNotOwned(Exception):
    """The run has ended elsewhere, so nothing it does counts any more."""


class _Lost(Exception):
    """Every try of an activity lost its worker or its answer."""


@dataclass(frozen=True)
class _End:
    status: RunEnd
    outcome: str = ""
    output: dict[str, Any] = field(default_factory=dict)
    needs_attention: bool = False


@dataclass
class _Fork:
    """The fork that the main path waits for."""

    key: str
    step: ParallelStep | ForEachStep
    limit: Limit
    # ``ok`` or ``fail``, once it is decided.
    decision: str = ""


@dataclass(frozen=True)
class _Gate:
    # Ends the pause early.
    woken: Callable[[], bool]
    check: Callable[[], Awaitable[None]]


@workflow.defn(name=messages.WORKFLOW)
class FlowRunWorkflow:
    @workflow.init
    def __init__(self, run: RunInput) -> None:
        """Signals and queries can come before ``run`` has begun, so everything is here."""
        self._run = run
        self._flow = parse_definition(run.definition)
        self._state = RunProgress.of(run)
        self._size = sizes.StateSize()
        self._size.note("", self._state.main.vars)
        for branch in self._state.branches:
            self._size.note(branch.key, branch.vars)
        self._fork: _Fork | None = None
        self._fork_bytes = 0
        self._branch_tasks: list[asyncio.Task[None]] = []
        self._deadline_passed = False
        self._not_owned = False
        self._crash: Exception | None = None

    @workflow.signal(name=messages.SIGNAL)
    def deliver_signal(self, signal: SignalMessage) -> None:
        self._state.receive(signal)

    @workflow.signal(name=messages.CANCEL)
    def cancel(self) -> None:
        """The API has checked that the run may still be cancelled. If the run has failed or
        reached its end meanwhile, it is too late."""
        self._state.cancelled = True

    @workflow.query(name=messages.RUN_STATE)
    def run_state(self) -> RunStateMessage:
        return RunStateMessage(trail=self._state.trail(), open=tuple(self._state.open_steps()))

    @workflow.run
    async def run(self, run: RunInput) -> None:
        try:
            if run.progress is None:
                await self._begin()
            await self._finalize(await self._work())
        except _RunNotOwned:
            # The activities that are under way will find out the same.
            self._cancel_branches()
            await self._branches_ended()

    async def _work(self) -> _End:
        if self._state.undoing is None:
            try:
                end = await self._main_path()
            except _Failed as failed:
                self._fail(failed.failure)
            else:
                # Branches that no join waited for. What they do is recorded, but the end stands.
                self._cancel_branches()
                await self._branches_ended()
                self._raise_if_broken()
                return end
        await self._branches_ended()
        self._raise_if_broken()
        return await self._undo()

    # ------------------------------------------------------------------------ main path

    async def _main_path(self) -> _End:
        main = self._state.main
        while True:
            await self._wait(main.resume_at)
            await self._continue_as_new_if_long()
            main.resume_at = main.doing = None
            if self._run.detached_step and main.step != self._run.detached_step:
                return _End(RunEnd.SUCCEEDED, outcome="detached_done")
            step = self._flow.steps[main.step]
            if isinstance(step, EndStep):
                return self._end(main, step)
            await self._advance(main, step)

    def _end(self, main: Position, step: EndStep) -> _End:
        now = workflow.now()
        if step.error_code:
            self._record(main.place, AttemptStatus.SUCCEEDED, began=now)
            raise _Failed(Failure(step.error_code, ErrorCategory.VALIDATION))
        output = {}
        for name, ref in self._flow.output.items():
            value = resolve_path(ref, self._context(main)) if is_ref(ref) else ref
            output[name] = None if value is MISSING else value
        if sizes.size_of(output) > sizes.MAX_PAYLOAD_BYTES:
            self._step_failed(main, step, sizes.PAYLOAD_TOO_LARGE, began=now)
        self._record(main.place, AttemptStatus.SUCCEEDED, began=now)
        return _End(RunEnd.SUCCEEDED, outcome=step.outcome, output=output)

    async def _wait(self, until: datetime | None, ready: Callable[[], bool] | None = None) -> None:
        """The main path waits here, and passes here between two steps: until that time or until
        ``ready``. A cancel and the deadline of the run end every wait and win every race.

        Without a time and ``ready`` there is nothing to wait for. It also returns when the run
        should continue as new, so the caller checks for that."""

        def goes_on() -> bool:
            return (ready is not None and ready()) or self._may_continue_as_new()

        while True:
            await self._check_run()
            if until is None and ready is None:
                return
            if goes_on() or (until is not None and workflow.now() >= until):
                return
            deadline = self._state.deadline.until
            await _pause(
                deadline if until is None else min(until, deadline),
                lambda: goes_on() or self._interrupted(),
            )

    def _interrupted(self) -> bool:
        return self._state.cancelled or self._not_owned or self._crash is not None

    def _raise_if_broken(self) -> None:
        if self._crash is not None:
            raise self._crash
        if self._not_owned:
            raise _RunNotOwned

    async def _check_run(self) -> None:
        state = self._state
        while True:
            self._raise_if_broken()
            if state.cancelled:
                raise _Failed(RUN_CANCELLED)
            if workflow.now() < state.deadline.until:
                return
            over = await self._is_over(WaitKind.DEADLINE, state.deadline)
            if over and not self._interrupted():
                self._deadline_passed = True
                raise _Failed(DEADLINE_EXCEEDED)

    async def _is_over(self, kind: WaitKind, limit: Limit, signal: str = "") -> bool:
        """Ask before a time limit counts: what was saved during an outage wins (AD-35)."""
        call = WaitCall(
            **self._call_fields(),
            kind=kind,
            since=limit.since,
            until=limit.until,
            signal=signal,
            seen_signals=tuple(self._state.seen_signals),
            extended_seconds=self._state.extended_seconds,
            credited_seconds=limit.credited_seconds,
        )
        answer = await self._ask("check_wait", call, WaitResult)
        if answer.cancelled:
            self._state.cancelled = True
        if answer.signal is not None:
            self._state.receive(answer.signal)
        extended = answer.until is not None and self._state.extend(limit, answer.until)
        return not (answer.cancelled or answer.signal is not None or extended)

    # ---------------------------------------------------------------------------- steps

    async def _advance(self, at: Position, step: Any) -> None:
        """One attempt of one step, or one wait. Raises ``_Failed`` if ``at`` cannot go on."""
        began = workflow.now()
        try:
            if isinstance(step, (ActionStep, RequestStep, PublishStep)):
                await self._attempt(at, step)
            elif isinstance(step, DecisionStep):
                cases = ((case.when, case.goto) for case in step.cases)
                chosen = steps.choose(cases, step.default, self._context(at))
                self._succeed(
                    at, chosen.target, began=began, case=chosen.case, checks=chosen.checks
                )
            elif isinstance(step, ComputeStep):
                self._keep(at, steps.compute(step.set, self._run.input, at.vars))
                self._succeed(at, step.next, began=began)
            elif isinstance(step, DelayStep):
                self._delay(at, step)
            elif isinstance(step, AwaitSignalStep):
                await self._await_signal(at, step)
            else:
                await self._run_fork(at, step)
        except StepFailed as failed:
            # Later than ``began`` if the step has waited.
            now = workflow.now()
            checks = getattr(failed, "checks", "")
            self._step_failed(at, step, failed.failure, began=now, checks=checks)

    def _delay(self, at: Position, step: DelayStep) -> None:
        now = workflow.now()
        if step.seconds:
            at.resume_at = now + timedelta(seconds=step.seconds)
            at.doing = self._doing(at.place, "WAITING")
        self._succeed(at, step.next, began=now)

    async def _attempt(self, at: Position, step: Step) -> None:
        hands_off = getattr(step, "detach", False) and self._run.detached_step != at.step
        task = calls.forward(step, hands_off=hands_off, connector_queues=self._run.connector_queues)
        call = StepCall(
            **self._call_fields(),
            branch=at.key,
            step=at.step,
            attempt=at.attempt,
            vars=calls.needed(step, at.vars),
            deadline_at=self._state.deadline.until,
        )
        self._check_room(at, call)
        began = workflow.now()
        at.doing = self._doing(at.place, "RUNNING")
        try:
            result = await self._perform(task, call, StepResult, self._gate(at))
        except _Lost:
            resolve = ResolveCall(**dict(call))
            result = await self._ask("resolve_step", resolve, StepResult)
        except (_Failed, _Stopped):
            await self._settle_abandoned(at, step, call, began)
            raise
        at.doing = None
        size = sizes.size_of(result)
        if at.key:
            self._fork_bytes += size
        self._note_effect(at, step, result)
        self._apply(at, step, result, began, too_large=size > sizes.MAX_PAYLOAD_BYTES)

    def _gate(self, at: Position) -> "_Gate":
        """Whether an attempt that waits for the database may still run. A join that is decided
        does not stop it: a running branch finishes its step (AD-17)."""
        state = self._state
        branch = at if isinstance(at, BranchState) else None

        def over() -> bool:
            if self._interrupted():
                return True
            return branch is not None and (state.undoing is not None or self._deadline_passed)

        async def check() -> None:
            if branch is None:
                await self._check_run()
                return
            if workflow.now() >= state.deadline.until and not over():
                # Only the main path asks whether the run is over.
                await workflow.wait_condition(
                    lambda: over()
                    or branch.cancel_requested
                    or workflow.now() < state.deadline.until
                )
            if self._deadline_passed:
                raise _Failed(DEADLINE_EXCEEDED)
            if over() or workflow.now() >= state.deadline.until:
                raise _Stopped

        # ``over`` alone ends the pause early. Its timer already ends at the deadline at the latest,
        # and to cancel a timer just as it fires is a race.
        return _Gate(over, check)

    async def _settle_abandoned(
        self, at: Position, step: Step, call: StepCall, began: datetime
    ) -> None:
        """The attempt is not run again. The database may still know that it took effect, or
        may have, and then it has to be recorded so that it can be undone."""
        resolve = ResolveCall(**dict(call))
        result = await self._ask("resolve_step", resolve, StepResult)
        at.doing = None
        if result.status != StepStatus.SUCCEEDED and not result.uncertain:
            return
        self._note_effect(at, step, result)
        if result.status == StepStatus.SUCCEEDED:
            self._state.save_for_undo(at, calls.needed(step, result.saved))
        failure = result.failure
        self._record(
            at.place,
            AttemptStatus.FAILED if failure else AttemptStatus.SUCCEEDED,
            began=began,
            failure=failure,
            http_status=result.http_status,
            duration_ms=result.duration_ms,
            build=result.build,
        )

    def _check_room(self, at: Position, call: StepCall) -> None:
        size = sizes.size_of(call)
        sizes.check_payload(size)
        if at.key:
            if self._fork_bytes + size > sizes.MAX_FORK_BYTES:
                raise StepFailed(sizes.PAYLOAD_TOO_LARGE)
            self._fork_bytes += size

    def _note_effect(self, at: Position, step: Step, result: StepResult) -> None:
        worked = result.status == StepStatus.SUCCEEDED
        if getattr(step, "no_return", False) and (worked or result.uncertain):
            self._state.final = True
        if getattr(step, "compensate", None) is not None:
            self._state.note_effect(at, worked=worked, uncertain=result.uncertain)

    def _apply(
        self, at: Position, step: Step, result: StepResult, began: datetime, *, too_large: bool
    ) -> None:
        details = {
            "began": began,
            "http_status": result.http_status,
            "duration_ms": result.duration_ms,
            "build": result.build,
        }
        if result.status == StepStatus.CANCELLED:
            raise _Failed(RUN_CANCELLED)
        if result.status == StepStatus.SUCCEEDED:
            try:
                if too_large:
                    raise StepFailed(sizes.PAYLOAD_TOO_LARGE)
                self._keep(at, {**at.vars, **result.saved})
            except StepFailed as failed:
                # The step did take effect, and its undo may need what it gave.
                self._state.save_for_undo(at, calls.needed(step, result.saved))
                self._step_failed(at, step, failed.failure, **details)
            else:
                self._succeed(at, step.next, **details)
            return
        failure = Failure(result.failure.code, ErrorCategory(result.failure.category))
        if failure.code == PRINCIPAL_REVOKED:
            raise _Failed(failure)
        wake = workflow.now() + timedelta(seconds=result.delay_seconds)
        if result.status == StepStatus.RETRY and wake < self._state.deadline.until:
            self._record(
                at.place,
                AttemptStatus.RETRYING,
                failure=failure,
                retry_delay_ms=int(result.delay_seconds * 1000),
                **details,
            )
            at.attempt += 1
            at.resume_at = wake
            at.doing = self._doing(at.place, "RETRYING")
            return
        self._step_failed(at, step, failure, **details)

    async def _await_signal(self, at: Position, step: AwaitSignalStep) -> None:
        """If a signal and the end of its wait come together, the signal wins."""
        state = self._state
        if state.wait is None:
            now = workflow.now()
            state.wait = SignalWait(since=now)
            if step.timeout_seconds:
                until = now + timedelta(seconds=step.timeout_seconds)
                state.wait.limit = Limit(since=now, until=until)
        at.doing = self._doing(at.place, "WAITING", since=state.wait.since)
        limit = state.wait.limit

        def arrived() -> SignalMessage | None:
            """Version 1 takes a late signal if nothing has noticed the end of the wait yet."""
            strict = limit is not None and self._run.semantics_version >= versions.SAFE_UNDO
            return state.find_signal(step.signal, limit.until if strict else None)

        while True:
            await self._wait(limit and limit.until, ready=lambda: arrived() is not None)
            await self._continue_as_new_if_long()
            signal = arrived()
            if signal is None and await self._is_over(WaitKind.SIGNAL, limit, step.signal):
                await self._check_run()
                signal = arrived()
                break
            if signal is not None:
                break
        at.doing = state.wait = None
        now = workflow.now()
        if signal is not None:
            state.consume(signal, now)
            sizes.check_payload(sizes.size_of(signal.payload))
            self._keep(at, steps.save(step.save, signal.payload, at.vars))
            self._succeed(at, step.next, began=now)
        elif step.on_timeout is not None:
            self._succeed(at, step.on_timeout, began=now, status=AttemptStatus.TIMED_OUT)
        else:
            self._step_failed(at, step, SIGNAL_TIMEOUT, began=now)

    # ---------------------------------------------------------------------------- forks

    async def _run_fork(self, at: Position, step: ParallelStep | ForEachStep) -> None:
        began = workflow.now()
        limits = self._run.limits
        plans = forks.plan(step, self._run.input, at.vars, max_items=limits.max_items)
        if not plans:
            self._keep(at, {**at.vars, at.step: []})
            self._succeed(at, step.next, began=began)
            return
        seconds = min(
            step.join.timeout_seconds or limits.default_join_timeout_seconds,
            limits.max_wait_seconds,
        )
        until = began + timedelta(seconds=seconds)
        fork = _Fork(at.step, step, Limit(since=began, until=until))
        self._record(at.place._replace(attempt=0), AttemptStatus.FORKED, began=began)
        at.doing = self._doing(at.place, "WAITING")
        if self._branches_are_done():
            self._fork_bytes = 0
        branches = [
            BranchState(
                fork=at.step,
                name=plan.name,
                index=plan.index,
                step=plan.start,
                vars=plan.vars,
                status=BranchStatus.HELD if plan.held else BranchStatus.PENDING,
            )
            for plan in plans
        ]
        self._state.branches.extend(branches)
        self._fork = fork
        try:
            try:
                for branch in branches:
                    if branch.status == BranchStatus.PENDING:
                        self._start_branch(branch)
                decided = await self._join(fork)
            finally:
                self._fork = None
            at.doing = None
            self._leave_fork(at, fork, branches, decided=decided)
        finally:
            # Those that have not ended yet forget theirs when they do.
            for branch in branches:
                if branch.ended:
                    self._forget_vars(branch)

    def _leave_fork(
        self, at: Position, fork: _Fork, branches: list[BranchState], *, decided: bool
    ) -> None:
        step, now = fork.step, workflow.now()
        if not decided:
            self._cancel_branches(fork.key)
            self._step_failed(at, step, JOIN_TIMEOUT, began=now)
            return
        outcomes = [
            BranchOutcome(item.name, item.index, item.status, item.error_code, item.vars)
            for item in branches
        ]
        if fork.decision == "ok":
            results = forks.results(step, outcomes, at.vars)
            self._keep(at, {**at.vars, at.step: results})
            self._succeed(at, step.next, began=now)
        else:
            failure = Failure(forks.first_failure(outcomes), ErrorCategory.INTERNAL)
            self._step_failed(at, step, failure, began=now)

    async def _join(self, fork: _Fork) -> bool:
        """False if the time was over first."""
        while True:
            await self._wait(fork.limit.until, ready=lambda: fork.decision != "")
            if fork.decision:
                return True
            over = await self._is_over(WaitKind.JOIN, fork.limit)
            await self._check_run()
            if over and not fork.decision:
                return False

    def _start_branch(self, branch: BranchState) -> None:
        branch.status = BranchStatus.PENDING
        self._branch_tasks.append(asyncio.create_task(self._run_branch(branch)))

    async def _run_branch(self, branch: BranchState) -> None:
        """Nobody awaits this task, so it reports every error itself."""
        try:
            await self._branch_path(branch)
        except _Stopped:
            self._end_branch(branch, BranchStatus.CANCELLED)
        except _Failed as failed:
            self._end_branch(branch, BranchStatus.FAILED, failed.failure.code)
        except _RunNotOwned:
            self._not_owned = True
            self._end_branch(branch, BranchStatus.CANCELLED)
        except Exception as crash:  # noqa: BLE001 - the main path raises it
            self._crash = crash

    async def _branch_path(self, branch: BranchState) -> None:
        while True:
            await self._branch_wait(branch)
            branch.resume_at = branch.doing = None
            branch.status = BranchStatus.RUNNING
            step = self._flow.steps[branch.step]
            if isinstance(step, BranchEndStep):
                self._record(branch.place, AttemptStatus.SUCCEEDED, began=workflow.now())
                self._end_branch(branch, BranchStatus.SUCCEEDED)
                return
            await self._advance(branch, step)

    async def _branch_wait(self, branch: BranchState) -> None:
        """A branch waits and passes here between two steps, like the main path in ``_wait``.
        Only the main path asks whether the run is over; the branch waits for the answer."""
        deadline = self._state.deadline

        def stopped() -> bool:
            return branch.ended or branch.cancel_requested

        if branch.resume_at is not None and not stopped():
            branch.status = BranchStatus.WAITING
            await _pause(branch.resume_at, stopped)
        if not stopped() and workflow.now() >= deadline.until:
            branch.status = BranchStatus.WAITING
            await workflow.wait_condition(lambda: stopped() or workflow.now() < deadline.until)
        if self._deadline_passed and not branch.ended:
            raise _Failed(DEADLINE_EXCEEDED)
        if stopped():
            raise _Stopped

    def _end_branch(self, branch: BranchState, status: BranchStatus, error_code: str = "") -> None:
        if branch.ended:
            return
        branch.status = status
        branch.error_code = error_code
        branch.ended_ms = self._since_start(workflow.now())
        branch.resume_at = branch.doing = None
        fork = self._fork
        if fork is None or fork.key != branch.fork:
            self._forget_vars(branch)
        elif not fork.decision:
            self._settle(fork)

    def _settle(self, fork: _Fork) -> None:
        """Decide the join, or let the next branches start. Both at once, in the same moment as
        the end of the branch, so no other branch can take a step in between."""
        branches = [branch for branch in self._state.branches if branch.fork == fork.key]
        counted = [branch.status for branch in branches]
        counts = JoinCounts(
            total=len(counted),
            succeeded=counted.count(BranchStatus.SUCCEEDED),
            failed=counted.count(BranchStatus.FAILED),
            cancelled=counted.count(BranchStatus.CANCELLED),
        )
        decision = evaluate_join(fork.step.join, counts)
        if decision != "open":
            fork.decision = decision
            self._cancel_branches(fork.key)
            return
        held = [branch for branch in branches if branch.status == BranchStatus.HELD]
        if held:
            room = fork.step.concurrency - (counts.active - len(held))
            for branch in held[:room]:
                self._start_branch(branch)

    def _cancel_branches(self, fork: str | None = None) -> None:
        """A branch with an activity under way stops after it, all others stop now."""
        for branch in self._state.branches:
            if branch.ended or fork not in (None, branch.fork):
                continue
            if branch.status == BranchStatus.RUNNING:
                branch.cancel_requested = True
            else:
                branch.status = BranchStatus.CANCELLED
                branch.ended_ms = self._since_start(workflow.now())
                branch.resume_at = branch.doing = None
                # The result of the fork that is waited for still shows what it changed.
                if self._fork is None or self._fork.key != branch.fork:
                    self._forget_vars(branch)

    def _branches_are_done(self) -> bool:
        return all(task.done() for task in self._branch_tasks)

    async def _branches_ended(self) -> None:
        if not self._branches_are_done():
            await workflow.wait_condition(self._branches_are_done)

    def _forget_vars(self, branch: BranchState) -> None:
        self._state.forget_vars(branch, self._flow)
        self._size.note(branch.key, branch.vars)

    # ----------------------------------------------------------------------------- undo

    def _fail(self, failure: Failure) -> None:
        """From here on a cancel and the deadline of the run change nothing."""
        state = self._state
        self._cancel_branches()
        wanted = not state.final
        if self._run.semantics_version < versions.SAFE_UNDO:
            # Version 1 decides now, whatever a branch that still works will have done.
            wanted = wanted and state.next_undo(self._run.semantics_version) is not None
        state.main.resume_at = state.main.doing = None
        state.undoing = Undoing(
            failure=as_message(failure), failed_step=state.main.step, wanted=wanted
        )

    async def _undo(self) -> _End:
        state = self._state
        while state.undoing.wanted:
            if state.main.resume_at is not None:
                await _pause(state.main.resume_at, self._may_continue_as_new)
            await self._continue_as_new_if_long()
            state.main.resume_at = state.main.doing = None
            effect = state.next_undo(self._run.semantics_version)
            if effect is None:
                break
            if not await self._undo_once(effect, state.undoing):
                return _End(RunEnd.COMPENSATION_FAILED, needs_attention=True)
        status = RunEnd.COMPENSATED if state.was_undone else RunEnd.FAILED
        return _End(status, needs_attention=state.final)

    async def _undo_once(self, effect: Effect, undoing: Undoing) -> bool:
        """One question or one undo. False if it has failed for good."""
        state = self._state
        step = self._flow.steps[effect.step]
        place = Place(effect.branch, effect.step, undoing.attempt)
        call = UndoCall(
            **self._call_fields(),
            **place._asdict(),
            vars=calls.needed(step, state.vars_of(effect.branch)),
            deadline_at=state.deadline.until,
            saved=calls.needed(step, effect.saved),
            uncertain=effect.uncertain,
            undo_began_at=undoing.undo_began_at,
            confirm_began_at=undoing.confirm_began_at,
        )
        began = workflow.now()
        state.main.doing = self._doing(place, "RUNNING")
        try:
            task = calls.undo(step, connector_queues=self._run.connector_queues)
            result = await self._perform(task, call, UndoResult)
        except _Lost:
            result = await self._settle_undo(step, call)
        state.main.doing = None
        retries = result.status == UndoStatus.RETRY
        self._record(
            place,
            AttemptStatus.RETRYING if retries else result.status,
            began=began,
            kind=result.kind,
            failure=result.failure,
            http_status=result.http_status,
            duration_ms=result.duration_ms,
            retry_delay_ms=int(result.delay_seconds * 1000) if retries else None,
            build=result.build,
        )
        if result.kind == CONFIRM:
            undoing.confirm_began_at = undoing.confirm_began_at or began
        else:
            undoing.undo_began_at = undoing.undo_began_at or began
        if result.status == UndoStatus.FAILED:
            return False
        if retries:
            undoing.attempt += 1
            state.main.doing = self._doing(place._replace(attempt=undoing.attempt), "RETRYING")
            state.main.resume_at = workflow.now() + timedelta(seconds=result.delay_seconds)
        elif result.kind == CONFIRM:
            effect.uncertain = False
            effect.saved = result.saved
            undoing.attempt = 1 if result.starts_over else undoing.attempt
        else:
            state.effects.remove(effect)
            undoing.next_effect()
        return True

    async def _settle_undo(self, step: ActionStep | RequestStep, call: UndoCall) -> UndoResult:
        """Only an action writes a receipt when it undoes a step. That can show that the undo was
        done, and otherwise it keeps a late worker from doing it after the run has ended."""
        failed = UndoResult(
            kind=COMPENSATION, status=UndoStatus.FAILED, failure=as_message(RUN_ABANDONED)
        )
        if not isinstance(step.compensate, ActionCompensation):
            return failed
        fields = {name: getattr(call, name) for name in StepCall.model_fields}
        resolve = ResolveCall(**fields, kind=COMPENSATION)
        settled = await self._ask("resolve_step", resolve, StepResult)
        if settled.status != StepStatus.SUCCEEDED:
            return failed
        return UndoResult(
            kind=COMPENSATION, status=UndoStatus.SUCCEEDED, starts_over=True, build=settled.build
        )

    async def _finalize(self, end: _End) -> None:
        undoing = self._state.undoing
        call = FinalizeCall(
            **self._call_fields(),
            status=end.status,
            outcome=end.outcome,
            output=end.output,
            failure=undoing and undoing.failure,
            failed_step=undoing.failed_step if undoing else "",
            needs_attention=end.needs_attention,
            trail=self._state.trail(),
            consumed_signals=tuple(self._state.consumed_signals),
        )
        await self._ask("finalize_run", call)

    # ----------------------------------------------------------------------- activities

    def _call_fields(self) -> dict[str, str]:
        owner = workflow.info().first_execution_run_id
        return {"run_id": self._run.run_id, "scope": self._run.scope, "owner": owner}

    async def _begin(self) -> None:
        await self._ask("begin_run", Call(**self._call_fields()))

    async def _ask(self, name: str, call: Call, result: type[Answer] | None = None) -> Answer:
        """For activities that settle something and can be repeated for ever."""
        task = calls.Task(name, calls.EFFECTS, SHORT)
        try:
            return await self._execute(task, call, result, FOREVER)
        except ActivityError as error:
            if _type_of(error) == messages.NOT_OWNED:
                raise _RunNotOwned from error
            raise

    async def _perform(
        self,
        task: calls.Task,
        call: StepCall,
        result: type[Answer],
        gate: "_Gate | None" = None,
    ) -> Answer:
        """For activities with an effect. While the database is away, one attempt of
        ``begin_run`` waits for it, so a long outage adds little to the history. A ``gate`` can
        end that wait, and raises if the attempt must not run any more."""
        pause = 1
        while True:
            try:
                return await self._execute(task, call, result, SIX_LOSSES)
            except ActivityError as error:
                if _type_of(error) == messages.NOT_OWNED:
                    raise _RunNotOwned from error
                if _type_of(error) != messages.DATABASE_UNAVAILABLE:
                    raise _Lost from error
            if gate is None:
                await workflow.sleep(pause)
                await self._begin()
            else:
                wake = workflow.now() + timedelta(seconds=pause)
                deadline = self._state.deadline.until
                if workflow.now() < deadline:
                    wake = min(wake, deadline)
                await _pause(wake, gate.woken)
                await gate.check()
                await self._begin()
                await gate.check()
                call = call.model_copy(update={"deadline_at": self._state.deadline.until})
            pause = min(pause * 2, MAX_DATABASE_PAUSE_SECONDS)

    async def _execute(
        self, task: calls.Task, call: Call, result: type[Answer] | None, policy: RetryPolicy
    ) -> Answer:
        return await workflow.execute_activity(
            task.activity,
            call,
            result_type=result,
            task_queue=calls.queue_beside(workflow.info().task_queue, task.queue),
            start_to_close_timeout=task.timeout,
            retry_policy=policy,
            priority=Priority(fairness_key=calls.fairness_key(self._run.scope)),
        )

    # ------------------------------------------------------------------------- the record

    def _context(self, at: Position) -> dict[str, Any]:
        return {"input": self._run.input, "vars": at.vars}

    def _since_start(self, at: datetime) -> int:
        return round((at - self._run.created_at).total_seconds() * 1000)

    def _doing(self, place: Place, status: str, since: datetime | None = None) -> OpenStepMessage:
        since_ms = self._since_start(since or workflow.now())
        return OpenStepMessage(**place._asdict(), status=status, since_ms=since_ms)

    def _keep(self, at: Position, values: dict[str, Any]) -> None:
        """New variables, unless they make the state too large."""
        if at.key:
            known = self._state.main.vars
            changed = {
                name: value
                for name, value in values.items()
                if name not in known or known[name] != value
            }
            self._size.replace(at.key, changed)
        else:
            self._size.replace("", values)
        at.vars = values

    def _record(
        self,
        place: Place,
        status: str,
        *,
        began: datetime,
        failure: Failure | messages.StepFailure | None = None,
        **details: Any,
    ) -> None:
        """One attempt, as ``audit`` writes it for the Postgres runner."""
        category = failure.category if failure else ""
        self._state.steps.append(
            trail.Step(
                step=place.step,
                status=str(status),
                branch=place.branch,
                attempt=place.attempt,
                at_ms=self._since_start(began),
                error_category=getattr(category, "value", category),
                error_code=safe_code(failure.code) if failure else "",
                **details,
            )
        )

    def _succeed(
        self,
        at: Position,
        next_step: str,
        *,
        status: AttemptStatus = AttemptStatus.SUCCEEDED,
        **details: Any,
    ) -> None:
        self._record(at.place, status, next_step=next_step, **details)
        at.move_to(next_step)

    def _step_failed(self, at: Position, step: Any, failure: Failure, **details: Any) -> None:
        """Go on at ``on_error``, or raise ``_Failed``."""
        target = steps.error_route(getattr(step, "on_error", None), failure)
        self._record(
            at.place, AttemptStatus.FAILED, failure=failure, next_step=target or "", **details
        )
        if target is None:
            raise _Failed(failure)
        at.move_to(target)

    # ------------------------------------------------------------------- continue as new

    def _may_continue_as_new(self) -> bool:
        info = workflow.info()
        is_long = (
            info.get_current_history_length() >= sizes.MAX_EVENTS
            or info.is_continue_as_new_suggested()
        )
        return is_long and self._branches_are_done()

    async def _continue_as_new_if_long(self) -> None:
        """Call only between two steps or in a wait, with no activity under way.

        A signal that arrives after this makes the server refuse to end the old history, and the
        SDK comes here again with the signal received."""
        if not self._may_continue_as_new():
            return
        await workflow.wait_condition(workflow.all_handlers_finished)
        progress = self._state.model_dump(mode="json")
        # ``progress`` holds the variables now.
        workflow.continue_as_new(self._run.model_copy(update={"progress": progress, "vars": {}}))


def _type_of(error: ActivityError) -> str | None:
    return error.cause.type if isinstance(error.cause, ApplicationError) else None


async def _pause(until: datetime, woken: Callable[[], bool]) -> None:
    """A durable timer that ends early when ``woken``."""
    while not woken() and (left := (until - workflow.now()).total_seconds()) > 0:
        try:
            await workflow.wait_condition(woken, timeout=left)
        except TimeoutError:
            pass
