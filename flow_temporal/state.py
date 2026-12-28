"""All that a run knows about itself. It can be written out in the middle and read back, so a
run that continued as new goes on as if nothing had happened."""

import base64
from collections.abc import Iterator
from datetime import datetime
from enum import StrEnum
from typing import Any, NamedTuple

from pydantic import BaseModel, Field, field_serializer, field_validator

from flow_common.errors import Failure
from flow_core.domain.schema.definition import FlowDefinition
from flow_core.domain.semantics import trail, versions
from flow_core.domain.semantics.trail import Trail, safe_code

from .calls import needed
from .messages import (
    ConsumedSignal,
    OpenStepMessage,
    RunInput,
    SignalMessage,
    StepFailure,
)

# The statuses and kinds that the Postgres runner writes. Their enums in ``flow_core.models``
# need Django.


class RunEnd(StrEnum):
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    COMPENSATED = "COMPENSATED"
    COMPENSATION_FAILED = "COMPENSATION_FAILED"


class AttemptStatus(StrEnum):
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    RETRYING = "RETRYING"
    FORKED = "FORKED"
    TIMED_OUT = "TIMED_OUT"


class BranchStatus(StrEnum):
    # Waits until a branch before it has ended.
    HELD = "HELD"
    PENDING = "PENDING"
    # Has an activity under way.
    RUNNING = "RUNNING"
    WAITING = "WAITING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


ENDED = frozenset({BranchStatus.SUCCEEDED, BranchStatus.FAILED, BranchStatus.CANCELLED})

COMPENSATION = "COMPENSATION"
CONFIRM = "CONFIRM"


class Limit(BaseModel):
    """A time limit. An outage of the runtime can move it (AD-35)."""

    since: datetime
    until: datetime
    # How much of ``until`` was added because of outages.
    credited_seconds: float = 0.0


class SignalWait(BaseModel):
    since: datetime
    # None: only the deadline of the run ends the wait.
    limit: Limit | None = None


class Place(NamedTuple):
    """One attempt of one step."""

    branch: str
    step: str
    attempt: int


class Position(BaseModel):
    """Where the main path or a branch is."""

    step: str
    attempt: int = 1
    vars: dict[str, Any] = Field(default_factory=dict)
    # Set after a delay step and before the next attempt: goes on at that time.
    resume_at: datetime | None = None
    # What is under way or waited for.
    doing: OpenStepMessage | None = None

    @property
    def key(self) -> str:
        """``fork:branch``, or empty on the main path."""
        return ""

    @property
    def place(self) -> Place:
        return Place(self.key, self.step, self.attempt)

    def move_to(self, step: str) -> None:
        self.step = step
        self.attempt = 1


class BranchState(Position):
    fork: str
    name: str
    index: int
    status: BranchStatus = BranchStatus.PENDING
    cancel_requested: bool = False
    error_code: str = ""
    ended_ms: int | None = None

    @property
    def key(self) -> str:
        return f"{self.fork}:{self.name}"

    @property
    def ended(self) -> bool:
        return self.status in ENDED


class Effect(BaseModel):
    """A step that took effect, or may have."""

    branch: str
    step: str
    # What an answer gave that never reached the variables.
    saved: dict[str, Any] = Field(default_factory=dict)
    uncertain: bool = False


class Undoing(BaseModel):
    """A run that has failed: why, and how far its undo is."""

    failure: StepFailure
    failed_step: str
    # False if nothing may be undone any more, or nothing had been done.
    wanted: bool
    attempt: int = 1
    # When the first attempt to undo the current step, and to ask about it, began.
    undo_began_at: datetime | None = None
    confirm_began_at: datetime | None = None

    def next_effect(self) -> None:
        self.attempt = 1
        self.undo_began_at = None
        self.confirm_began_at = None


class RunProgress(BaseModel):
    main: Position
    deadline: Limit
    # What outages have added to all limits of the run together.
    extended_seconds: float = 0.0
    cancelled: bool = False
    # Signals that nothing has waited for yet, by id, and the ids of all that ever arrived.
    signals: list[SignalMessage] = Field(default_factory=list)
    seen_signals: list[int] = Field(default_factory=list)
    consumed_signals: list[ConsumedSignal] = Field(default_factory=list)
    # The wait for a signal that is under way.
    wait: SignalWait | None = None
    steps: list[trail.Step] = Field(default_factory=list)
    branches: list[BranchState] = Field(default_factory=list)
    # In the order of the last attempt of each step.
    effects: list[Effect] = Field(default_factory=list)
    # A ``no_return`` step took effect, or may have.
    final: bool = False
    undoing: Undoing | None = None

    @field_serializer("steps", when_used="json")
    def _pack(self, steps: list[trail.Step]) -> str:
        """A tenth of the size of the same steps as JSON."""
        return encoded(Trail(steps=tuple(steps)))

    @field_validator("steps", mode="before")
    @classmethod
    def _unpack(cls, value: Any) -> Any:
        if isinstance(value, str):
            return list(trail.decode(base64.b64decode(value)).steps)
        return value

    @classmethod
    def of(cls, run: RunInput) -> "RunProgress":
        if run.progress is not None:
            return cls.model_validate(run.progress)
        return cls(
            main=Position(step=run.start_step, vars=run.vars),
            deadline=Limit(since=run.created_at, until=run.deadline_at),
        )

    def extend(self, limit: Limit, until: datetime) -> bool:
        """Whether that is later than before."""
        added = (until - limit.until).total_seconds()
        if added <= 0:
            return False
        limit.until = until
        limit.credited_seconds += added
        self.extended_seconds += added
        return True

    # -------------------------------------------------------------------------- signals

    def receive(self, signal: SignalMessage) -> None:
        """A signal can arrive twice: from the caller and from the sweeper."""
        if signal.id in self.seen_signals:
            return
        self.seen_signals.append(signal.id)
        self.signals.append(signal)
        self.signals.sort(key=lambda item: item.id)

    def find_signal(self, name: str, before: datetime | None) -> SignalMessage | None:
        """The oldest signal of that name that was saved ``before`` that time."""
        for signal in self.signals:
            if signal.name == name and (before is None or signal.received_at < before):
                return signal
        return None

    def consume(self, signal: SignalMessage, at: datetime) -> None:
        self.signals.remove(signal)
        self.consumed_signals.append(ConsumedSignal(id=signal.id, at=at))

    # -------------------------------------------------------------------------- effects

    def note_effect(self, at: Position, *, worked: bool, uncertain: bool) -> None:
        """Call after each attempt of a step that declares its undo. The step takes the place of
        its last attempt. If any attempt may have taken effect, a later refusal does not
        settle that."""
        known = self._effect_of(at.key, at.step)
        if known is not None:
            self.effects.remove(known)
        if worked or uncertain or known is not None:
            self.effects.append(Effect(branch=at.key, step=at.step, uncertain=not worked))

    def save_for_undo(self, at: Position, saved: dict[str, Any]) -> None:
        """What a step gave, if it took effect and then failed."""
        effect = self._effect_of(at.key, at.step)
        if effect is not None:
            effect.saved = saved

    def _effect_of(self, branch: str, step: str) -> Effect | None:
        found = (item for item in self.effects if (item.branch, item.step) == (branch, step))
        return next(found, None)

    def next_undo(self, semantics_version: int) -> Effect | None:
        """The last step that is still to be undone. Version 1 knows only certain effects."""
        for effect in reversed(self.effects):
            if semantics_version >= versions.SAFE_UNDO or not effect.uncertain:
                return effect
        return None

    @property
    def was_undone(self) -> bool:
        return any(step.kind == COMPENSATION for step in self.steps)

    def vars_of(self, branch_key: str) -> dict[str, Any]:
        for branch in self.branches:
            if branch.key == branch_key:
                return branch.vars
        return self.main.vars

    def forget_vars(self, branch: BranchState, flow: FlowDefinition) -> None:
        """Once a branch and its fork are over, only the undo reads its variables."""
        kept: dict[str, Any] = {}
        for effect in self.effects:
            if effect.branch == branch.key:
                kept |= needed(flow.steps[effect.step], branch.vars)
        branch.vars = kept

    # ---------------------------------------------------------------------------- views

    def trail(self) -> str:
        ordered = sorted(self.branches, key=lambda item: (item.fork, item.index, item.name))
        return encoded(
            Trail(
                steps=tuple(self.steps),
                branches=tuple(
                    trail.Branch(
                        fork=branch.fork,
                        name=branch.name,
                        status=branch.status,
                        error_code=safe_code(branch.error_code),
                        ended_ms=branch.ended_ms,
                    )
                    for branch in ordered
                ),
            )
        )

    def open_steps(self) -> Iterator[OpenStepMessage]:
        for position in (self.main, *self.branches):
            if position.doing is not None:
                yield position.doing


def encoded(record: Trail) -> str:
    return base64.b64encode(trail.encode(record)).decode()


def as_message(failure: Failure) -> StepFailure:
    return StepFailure(code=failure.code, category=failure.category.value)
