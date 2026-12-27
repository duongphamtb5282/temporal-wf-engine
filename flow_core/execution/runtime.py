"""What the engine needs from whatever executes a run (AD-1, AD-39).

The engine writes the row first and calls the runtime after the commit. So every method can be
called again for the same row, and a call that never arrived is repeated from the row.

``engine/delivery.py`` makes these calls for the service. Nothing else has to."""

import threading
from dataclasses import dataclass
from typing import Protocol

from django.utils.module_loading import import_string

from flow_common import clock, conf
from flow_legacy.dispatch import schedule

from ..domain.schema.definition import FlowDefinition
from ..domain.semantics.trail import Trail
from ..models import FlowRun, FlowSignal, RunStatus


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


# In these a cancel makes the run due at once. In any other a worker has it, and will notice.
WOKEN_BY_CANCEL = (RunStatus.PENDING, RunStatus.WAITING, RunStatus.FORKED)


class PostgresRuntime:
    """The runner of this package. It works from the rows, so to tell it something means to make
    the run due and to wake a worker. Call it in the transaction that writes the row: a run that
    was not made due would sleep on."""

    def start(self, run: FlowRun) -> None:
        schedule("run", run.pk)

    def signal(self, signal: FlowSignal) -> None:
        woken = FlowRun.objects.filter(
            pk=signal.run_id, status=RunStatus.WAITING, awaiting_signal=signal.name
        ).update(resume_at=clock.now())
        if woken:
            schedule("run", signal.run_id)

    def cancel(self, run: FlowRun) -> None:
        """``run`` has the status it had when the cancel was saved, which also made it due."""
        if run.status in WOKEN_BY_CANCEL:
            schedule("run", run.pk)

    def unsupported(self, definition: FlowDefinition) -> list[str]:
        return []


POSTGRES = PostgresRuntime()

_remote: dict[str, RemoteRuntime] = {}
_creating = threading.Lock()


def get(name: str) -> Runtime:
    """Raises ``RuntimeMisconfigured`` if this process has no such runtime."""
    return POSTGRES if name == conf.POSTGRES_RUNTIME else get_remote(name)


def get_remote(name: str) -> RemoteRuntime:
    """The runtime that ``RULE_ENGINE_RUNTIMES`` has under this name, made once per process."""
    if name not in _remote:
        with _creating:
            if name not in _remote:
                _remote[name] = _create(name)
    return _remote[name]


def _create(name: str) -> RemoteRuntime:
    """The class must not connect here. Its options may be secret, so the message does not repeat
    what an unexpected error says about them."""
    entry = conf.runtimes().get(name)
    if entry is None:
        raise RuntimeMisconfigured(f"There is no runtime {name}.")
    options = {key: value for key, value in entry.items() if key != "CLASS"}
    try:
        return import_string(entry["CLASS"])(name, options)
    except RuntimeMisconfigured:
        raise
    except Exception as exc:
        raise RuntimeMisconfigured(
            f"The runtime {name} cannot be set up ({type(exc).__name__})."
        ) from exc


def why_not(name: str, definition: FlowDefinition | None) -> list[str]:
    """Why new runs of a flow with this definition cannot use the runtime, one sentence for each
    reason. A flow without a definition yet needs only a runtime that exists."""
    try:
        runtime = get(name)
    except RuntimeMisconfigured as exc:
        return [str(exc)]
    return [] if definition is None else runtime.unsupported(definition)
