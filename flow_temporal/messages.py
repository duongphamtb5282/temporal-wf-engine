"""What the client, the workflow and the activities tell each other.

Stored histories hold these models for as long as a run lasts. So a field is only ever added,
with a default, and never renamed or removed. No Django in here: the workflow imports it.

The workflow measures the size of ``StepCall`` and ``StepResult`` and decides by it (AD-8). A new
field changes that size, so for these two it also needs ``workflow.patched``."""

from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

WORKFLOW = "FlowRun"
SIGNAL = "deliver_signal"
CANCEL = "cancel"
RUN_STATE = "run_state"

# Queue of the workflow. A deployment can put a prefix before the names of all its queues.
FLOW_QUEUE = "flow"

# Types of the errors that activities raise. Business failures are results, never errors.
NOT_OWNED = "RunNotOwned"  # the run has ended, or belongs to another workflow. Not retried.
DATABASE_UNAVAILABLE = "DatabaseUnavailable"  # retried without a limit
INVALID_CALL = "InvalidCall"  # the workflow asked for what can never be done. Not retried.
ACTIVITY_FAILED = "ActivityFailed"  # anything else. Retried; the log of the worker says what.


def workflow_id(run_id: str) -> str:
    return f"run:{run_id}"


class _Message(BaseModel):
    model_config = ConfigDict(frozen=True, extra="ignore")


class EngineLimits(_Message):
    """Settings of the engine, frozen when the run starts."""

    max_items: int
    default_join_timeout_seconds: int
    max_wait_seconds: int


class RunInput(_Message):
    run_id: str
    scope: str
    flow: str
    definition: dict[str, Any]
    input: dict[str, Any]
    vars: dict[str, Any] = Field(default_factory=dict)
    start_step: str
    # Set in a run that does the work of one detached step.
    detached_step: str = ""
    semantics_version: int
    created_at: datetime
    deadline_at: datetime
    limits: EngineLimits
    # Connectors whose requests go to a queue of their own, ``requests.<connector>``.
    connector_queues: tuple[str, ...] = ()
    # Where the workflow goes on after it continued as new. It alone reads and writes this.
    progress: dict[str, Any] | None = None


class SignalMessage(_Message):
    # The key of the row. A signal can arrive twice.
    id: int
    name: str
    payload: dict[str, Any]
    received_at: datetime


class OpenStepMessage(_Message):
    """The fields of ``runtime.OpenStep``."""

    step: str
    status: str
    branch: str = ""
    attempt: int = 1
    since_ms: int = 0


class RunStateMessage(_Message):
    """Answer of the query ``run_state``. ``trail`` holds the finished attempts as
    ``semantics.trail`` encodes them, in base64."""

    trail: str
    open: tuple[OpenStepMessage, ...] = ()


# ----------------------------------------------------------------------------- activities


class Call(_Message):
    """Every activity gets these. ``owner`` is the first execution id of the workflow."""

    run_id: str
    scope: str
    owner: str


class StepCall(Call):
    """Input of ``run_action``, ``send_request``, ``queue_message`` and ``spawn_child``."""

    # ``fork:branch``, or empty on the main path.
    branch: str = ""
    step: str
    # Which attempt of the flow this is. Never Temporal's own count.
    attempt: int = 1
    vars: dict[str, Any]
    deadline_at: datetime


class StepStatus(StrEnum):
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    # Failed, and to be tried again after ``delay_seconds``.
    RETRY = "RETRY"
    # The run was cancelled right before a ``no_return`` step, which did not happen.
    CANCELLED = "CANCELLED"


class StepFailure(_Message):
    code: str
    # The value of an ``ErrorCategory``.
    category: str


class StepResult(_Message):
    status: StepStatus
    # Only what the step adds to the variables.
    saved: dict[str, Any] = Field(default_factory=dict)
    failure: StepFailure | None = None
    http_status: int | None = None
    duration_ms: int = 0
    delay_seconds: float = 0.0
    # Failed, but may have taken effect, in this attempt or an earlier one.
    uncertain: bool = False
    # The build of the worker, if the step has an effect.
    build: str = ""


class UndoCall(StepCall):
    """Input of ``run_compensation``. ``vars`` are those of the branch of the step."""

    # What an answer gave that never reached the variables.
    saved: dict[str, Any] = Field(default_factory=dict)
    uncertain: bool = False
    # When the first attempt to undo the step, and to ask about it, began.
    undo_began_at: datetime | None = None
    confirm_began_at: datetime | None = None


class UndoStatus(StrEnum):
    SUCCEEDED = "SUCCEEDED"
    # There was nothing to undo.
    SKIPPED = "SKIPPED"
    FAILED = "FAILED"
    RETRY = "RETRY"


class UndoResult(_Message):
    """One question or one undo. After a question that ``SUCCEEDED`` the step did take effect
    and ``saved`` is what it gave, so the undo itself is still to come."""

    # COMPENSATION or CONFIRM, as in ``StepKind``.
    kind: str
    status: UndoStatus
    saved: dict[str, Any] = Field(default_factory=dict)
    failure: StepFailure | None = None
    http_status: int | None = None
    duration_ms: int = 0
    delay_seconds: float = 0.0
    # Whether the next attempt counts from 1 again.
    starts_over: bool = False
    build: str = ""


class ResolveCall(StepCall):
    """Input of ``resolve_step``: settles an attempt whose worker was lost for good. It gives
    the saved result if there is one. If not, it makes sure that a late worker cannot act any
    more and answers ``RUN_ABANDONED``."""

    # FORWARD, or COMPENSATION for an action that undoes the step, as in ``StepKind``.
    kind: str = "FORWARD"


class WaitKind(StrEnum):
    SIGNAL = "SIGNAL"
    JOIN = "JOIN"
    DEADLINE = "DEADLINE"


class WaitCall(Call):
    """Input of ``check_wait``, asked before a time limit counts as reached (AD-35)."""

    kind: WaitKind
    # When the wait, the fork or the run began, and the limit that was reached.
    since: datetime
    until: datetime
    signal: str = ""
    seen_signals: tuple[int, ...] = ()
    # How much was added to limits of this run before because of outages.
    extended_seconds: float = 0.0
    # How much of that was added to this limit, so that ``until`` is already later by it.
    credited_seconds: float = 0.0


class WaitResult(_Message):
    """At most one is set. None of them: the time is over."""

    cancelled: bool = False
    signal: SignalMessage | None = None
    until: datetime | None = None


class ConsumedSignal(_Message):
    id: int
    at: datetime


class FinalizeCall(Call):
    """The end of a run. ``trail`` holds its steps and branches as ``semantics.trail`` encodes
    them, in base64. The activity adds signals and controls from the database."""

    # A final ``RunStatus``.
    status: str
    outcome: str = ""
    output: dict[str, Any] = Field(default_factory=dict)
    failure: StepFailure | None = None
    failed_step: str = ""
    needs_attention: bool = False
    trail: str
    consumed_signals: tuple[ConsumedSignal, ...] = ()
