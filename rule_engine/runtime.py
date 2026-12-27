"""What the engine needs from whatever executes a run (AD-1, AD-39).

The engine writes the row first and calls the runtime after the commit. So every method can be
called again for the same row, and a call that never arrived is repeated from the row."""

from dataclasses import dataclass
from typing import Protocol

from .models import FlowRun, FlowSignal
from .schema.definition import FlowDefinition
from .semantics.trail import Trail


class RuntimeUnavailable(Exception):
    """The runtime did not answer. Try again later."""


class RunClosed(Exception):
    """The runtime has ended the run already."""


class RuntimeMisconfigured(Exception):
    """A person has to act, for example because a certificate was refused."""


@dataclass(frozen=True)
class OpenStep:
    """A step that is under way. Its time is in milliseconds since the run was created."""

    step: str
    # RUNNING, WAITING or RETRYING.
    status: str
    # ``fork:branch``, or empty on the main path.
    branch: str = ""
    attempt: int = 1
    since_ms: int = 0


@dataclass(frozen=True)
class RunState:
    """How far a run has come: the finished attempts, and what is under way."""

    trail: Trail
    open: tuple[OpenStep, ...] = ()


class Runtime(Protocol):
    def start(self, run: FlowRun) -> None: ...

    def signal(self, signal: FlowSignal) -> None: ...

    def cancel(self, run: FlowRun) -> None: ...

    def describe(self, run: FlowRun) -> RunState: ...

    def unsupported(self, definition: FlowDefinition) -> list[str]:
        """Why the runtime cannot run such a flow, one sentence for each reason."""
        ...


class RemoteRuntime(Runtime, Protocol):
    """A runtime with a memory of its own, which can be down or lose a run."""

    def ping(self) -> None: ...

    def is_open(self, run: FlowRun) -> bool: ...
