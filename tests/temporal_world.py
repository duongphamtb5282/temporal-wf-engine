"""Runs ``FlowRunWorkflow`` on Temporal's time-skipping test server with scripted activities.

One server and one set of workers serve all tests of a session. Each run has a ``World``, which
plays the activities of that run and writes down how they were called."""

import asyncio
import base64
import time
import uuid
from collections import deque
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from temporalio import activity
from temporalio.api.testservice.v1 import LockTimeSkippingRequest, UnlockTimeSkippingRequest
from temporalio.client import WorkflowExecutionStatus, WorkflowHandle, WorkflowHistory
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, Worker

from flow_core.domain.schema.definition import parse_definition
from flow_core.domain.semantics import trail
from flow_temporal import messages
from flow_temporal.messages import (
    Call,
    EngineLimits,
    FinalizeCall,
    ResolveCall,
    RunInput,
    RunStateMessage,
    SignalMessage,
    StepCall,
    StepFailure,
    StepResult,
    StepStatus,
    UndoCall,
    UndoResult,
    UndoStatus,
    WaitCall,
    WaitResult,
)
from flow_temporal.workflow import FlowRunWorkflow

PREFIX = "test-"
# Of real time. Only a mistake needs so long, or a very busy machine.
PATIENCE_SECONDS = 120
LIMITS = EngineLimits(max_items=100, default_join_timeout_seconds=900, max_wait_seconds=30 * 86400)

INPUTS = {
    "begin_run": Call,
    "run_action": StepCall,
    "send_request": StepCall,
    "queue_message": StepCall,
    "spawn_child": StepCall,
    "run_compensation": UndoCall,
    "resolve_step": ResolveCall,
    "check_wait": WaitCall,
    "finalize_run": FinalizeCall,
}
STEP_ACTIVITIES = ("run_action", "send_request", "queue_message", "spawn_child")


# ------------------------------------------------------------------------ what activities say


def done(**saved: Any) -> StepResult:
    return StepResult(status=StepStatus.SUCCEEDED, saved=saved, build="b1")


def failed(code: str = "HTTP_404", category: str = "NOT_FOUND", **extra: Any) -> StepResult:
    failure = StepFailure(code=code, category=category)
    return StepResult(status=StepStatus.FAILED, failure=failure, **extra)


def retry(delay: float, code: str = "HTTP_503", **extra: Any) -> StepResult:
    failure = StepFailure(code=code, category="UNAVAILABLE")
    return StepResult(status=StepStatus.RETRY, failure=failure, delay_seconds=delay, **extra)


CANCELLED = StepResult(status=StepStatus.CANCELLED)


def undone(status: UndoStatus = UndoStatus.SUCCEEDED, **extra: Any) -> UndoResult:
    return UndoResult(**{"kind": "COMPENSATION", "status": status, "starts_over": True, **extra})


def undo_failed(
    status: UndoStatus = UndoStatus.FAILED, code: str = "HTTP_422", **extra: Any
) -> UndoResult:
    failure = StepFailure(code=code, category="VALIDATION")
    return undone(status, **{"failure": failure, "starts_over": False, **extra})


def not_owned() -> ApplicationError:
    return ApplicationError("gone", type=messages.NOT_OWNED, non_retryable=True)


def no_database() -> ApplicationError:
    return ApplicationError("no database", type=messages.DATABASE_UNAVAILABLE)


def worker_lost() -> ApplicationError:
    """Temporal counts it like a timeout."""
    return ApplicationError("lost", type="Lost")


Answer = Any  # a result, an exception, or an async function of the call that gives one


@dataclass
class Asked:
    name: str
    call: Any
    queue: str
    timeout: timedelta
    fairness_key: str | None


class World:
    """``answers`` holds what the activities of a step say, one after the other: under the key of
    the step, ``fork:branch/step`` for one branch, ``undo step`` for an undo, or the name of
    another activity. Without an answer, all goes well."""

    def __init__(self, **answers: Iterable[Answer]):
        self.answers = {name: deque(items) for name, items in answers.items()}
        self.asked: list[Asked] = []
        self.final: FinalizeCall | None = None

    def script(self, name: str, *answers: Answer) -> "World":
        self.answers.setdefault(name, deque()).extend(answers)
        return self

    async def play(self, name: str, call: Any) -> Any:
        info = activity.info()
        key = info.priority.fairness_key
        self.asked.append(Asked(name, call, info.task_queue, info.start_to_close_timeout, key))
        answer = self._next(name, call)
        if callable(answer):
            answer = await answer(call)
        if isinstance(answer, BaseException):
            raise answer
        if name == "finalize_run":
            assert self.final is None, "the run ended twice"
            self.final = call
        return self.usual(name, call) if answer is None else answer

    def usual(self, name: str, call: Any) -> Any:
        if name in STEP_ACTIVITIES:
            return done()
        if name == "resolve_step":
            return failed("RUN_ABANDONED", "INTERNAL")
        if name == "run_compensation":
            return undone()
        return WaitResult() if name == "check_wait" else None

    def _next(self, name: str, call: Any) -> Answer | None:
        keys = [name]
        if name in STEP_ACTIVITIES or name == "run_compensation":
            place = f"{call.branch}/{call.step}" if call.branch else call.step
            undo = "undo " if name == "run_compensation" else ""
            keys = [f"{undo}{place}", f"{undo}{call.step}"]
        for key in keys:
            if self.answers.get(key):
                return self.answers[key].popleft()
        return None

    def calls(self, name: str) -> list[Any]:
        return [asked.call for asked in self.asked if asked.name == name]

    def places(self, *names: str) -> list[str]:
        """The steps whose activities ran, in order, as ``fork:branch/step``."""
        return [
            f"{asked.call.branch}/{asked.call.step}" if asked.call.branch else asked.call.step
            for asked in self.asked
            if asked.name in (names or STEP_ACTIVITIES)
        ]


class Blocked:
    """An activity that stays under way until the test lets it end."""

    def __init__(self, answer: Answer = None):
        self.answer = answer
        self.started = asyncio.Event()
        self.may_end = asyncio.Event()

    async def __call__(self, call: Any) -> Answer:
        self.started.set()
        await self.may_end.wait()
        return self.answer

    def release(self) -> None:
        self.may_end.set()


# -------------------------------------------------------------------------------- the server


@dataclass
class Game:
    """One run, while it is under way."""

    env: WorkflowEnvironment
    handle: WorkflowHandle
    input: RunInput
    world: World
    _ids: list[int] = field(default_factory=list)

    async def now(self) -> datetime:
        return await self.env.get_current_time()

    async def advance_to(self, seconds: float) -> None:
        """Until that long after the start, when nothing is under way."""
        await self.skip_to(seconds)
        await self.settle()

    async def skip_to(self, seconds: float, *, under_way: int = 0) -> None:
        """The clock of the server also runs by itself, so steps from one moment to the next
        would add up to more than they say. Each activity that is ``under_way`` keeps the server
        from skipping time, which is undone here."""
        left = self.input.created_at + timedelta(seconds=seconds) - await self.now()
        server = self.env.client.test_service
        for _ in range(under_way):
            await server.unlock_time_skipping(UnlockTimeSkippingRequest())
        try:
            if left > timedelta(0):
                await self.env.sleep(left)
        finally:
            for _ in range(under_way):
                await server.lock_time_skipping(LockTimeSkippingRequest())

    async def signal(
        self, name: str, payload: dict[str, Any] | None = None, *, id: int = 0, saved_at=None
    ) -> None:
        self._ids.append(id or len(self._ids) + 1)
        await self.handle.signal(
            messages.SIGNAL,
            SignalMessage(
                id=self._ids[-1],
                name=name,
                payload=payload or {},
                received_at=saved_at or await self.now(),
            ),
        )

    async def cancel(self) -> None:
        await self.handle.signal(messages.CANCEL)

    async def state(self) -> RunStateMessage:
        return await self.handle.query(messages.RUN_STATE, result_type=RunStateMessage)

    async def is_open(self) -> bool:
        return (await self.handle.describe()).status == WorkflowExecutionStatus.RUNNING

    async def until(self, holds: Callable[[RunStateMessage], bool]) -> RunStateMessage:
        end = time.monotonic() + PATIENCE_SECONDS / 2
        while time.monotonic() < end:
            state = await self.state()
            if holds(state):
                return state
            await asyncio.sleep(0.01)
        raise AssertionError(f"never happened; last state: {state.open} {steps_of(state.trail)}")

    async def settle(self) -> None:
        """Until the run has ended or does nothing but wait."""
        end = time.monotonic() + PATIENCE_SECONDS / 2
        while time.monotonic() < end:
            if not await self.is_open():
                return
            state = await self.state()
            if state.open and all(item.status != "RUNNING" for item in state.open):
                return
            await asyncio.sleep(0.01)
        raise AssertionError(f"never settled: {state.open}")


@dataclass
class Finished:
    world: World
    final: FinalizeCall | None
    trail: trail.Trail | None
    histories: list[WorkflowHistory]
    input: RunInput

    @property
    def code(self) -> str:
        return self.final.failure.code if self.final.failure else ""

    @property
    def rows(self) -> list[str]:
        return describe(self.trail)

    @property
    def undone(self) -> list[str]:
        return self.world.places("run_compensation")


Play = Callable[[Game], Awaitable[None]]


def steps_of(encoded: str) -> tuple[trail.Step, ...]:
    return trail.decode(base64.b64decode(encoded)).steps


PREFIXES = {"FORWARD": "", "COMPENSATION": "undo ", "CONFIRM": "confirm "}


def describe(found: trail.Trail) -> list[str]:
    """Each attempt as ``fork:branch/step#attempt STATUS CODE``, as in the conformance suite."""
    return [
        f"{PREFIXES[step.kind]}{step.branch + '/' if step.branch else ''}{step.step}"
        f"#{step.attempt} {step.status} {step.error_code}".rstrip()
        for step in found.steps
    ]


class Temporal:
    def __init__(self, path: str):
        self.worlds: dict[str, World] = {}
        self._runner = asyncio.Runner()
        self._path = path
        self._runner.run(self._start())

    async def _start(self) -> None:
        self.env = await WorkflowEnvironment.start_time_skipping(
            data_converter=pydantic_data_converter, test_server_existing_path=self._path
        )
        plays = {name: self._activity(name, model) for name, model in INPUTS.items()}
        effects = [play for name, play in plays.items() if name != "send_request"]
        requests = [plays["send_request"], plays["run_compensation"]]
        client = self.env.client
        self._workers = [
            Worker(client, task_queue=f"{PREFIX}flow", workflows=[FlowRunWorkflow]),
            Worker(client, task_queue=f"{PREFIX}effects", activities=effects),
            Worker(client, task_queue=f"{PREFIX}requests", activities=requests),
        ]
        for worker in self._workers:
            await worker.__aenter__()

    def _activity(self, name: str, model: type) -> Callable:
        async def play(call):
            return await self.worlds[call.run_id].play(name, call)

        play.__annotations__ = {"call": model}
        return activity.defn(name=name)(play)

    async def _stop(self) -> None:
        for worker in self._workers:
            await worker.__aexit__(None, None, None)
        await self.env.shutdown()

    def close(self) -> None:
        self._runner.run(self._stop())
        self._runner.close()

    def play(
        self,
        definition: dict[str, Any],
        world: World | None = None,
        during: Play | None = None,
        *,
        first: tuple[str, list[Any]] | None = None,
        input: dict[str, Any] | None = None,  # noqa: A002
        version: int = 2,
        limits: EngineLimits = LIMITS,
        **extra: Any,
    ) -> Finished:
        """Start a run, do ``during`` to it and wait for its end. Then replay each history: the
        same code must take the same decisions."""
        world = world or World()
        return self._runner.run(
            self._play(definition, world, during, first, input or {}, version, limits, extra)
        )

    async def _play(
        self, definition, world, during, first, run_input, version, limits, extra
    ) -> Finished:
        now = await self.env.get_current_time()
        seconds = parse_definition(definition).limits.deadline_seconds
        run = RunInput(
            **{
                "run_id": str(uuid.uuid4()),
                "scope": "acme",
                "flow": "orders",
                "definition": definition,
                "input": run_input,
                "start_step": definition["start"],
                "semantics_version": version,
                "created_at": now,
                "deadline_at": now + timedelta(seconds=seconds),
                "limits": limits,
                **extra,
            }
        )
        self.worlds[run.run_id] = world
        handle = await self.env.client.start_workflow(
            messages.WORKFLOW,
            run,
            id=messages.workflow_id(run.run_id),
            task_queue=f"{PREFIX}flow",
            **({"start_signal": first[0], "start_signal_args": first[1]} if first else {}),
        )
        game = Game(self.env, handle, run, world)
        try:
            if during is not None:
                async with asyncio.timeout(PATIENCE_SECONDS):
                    await during(game)
            async with asyncio.timeout(PATIENCE_SECONDS):
                await handle.result()
        except BaseException:
            # The server never skips time again if a run stops with an activity under way.
            await self._stop()
            await self._start()
            raise
        histories = await self._histories(handle)
        await self._replay(histories)
        found = None
        if world.final is not None:
            found = trail.decode(base64.b64decode(world.final.trail))
        return Finished(world, world.final, found, histories, run)

    async def _histories(self, handle: WorkflowHandle) -> list[WorkflowHistory]:
        """One for each execution: a run that continued as new has several."""
        found = []
        run_id = handle.first_execution_run_id
        while run_id:
            history = await self.env.client.get_workflow_handle(
                handle.id, run_id=run_id
            ).fetch_history()
            found.append(history)
            end = history.events[-1].workflow_execution_continued_as_new_event_attributes
            run_id = end.new_execution_run_id
        return found

    async def _replay(self, histories: list[WorkflowHistory]) -> None:
        replayer = Replayer(workflows=[FlowRunWorkflow], data_converter=pydantic_data_converter)
        for history in histories:
            await replayer.replay_workflow(history)
