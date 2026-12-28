"""The only module that connects to Temporal (AD-39). Everything else gets its connection here.

The code around it is synchronous, and the SDK is not. So one daemon thread for each process runs
an event loop, which holds one connection for each cluster. Both are made when first needed, and
made again after a fork, because neither threads nor connections survive one. A caller waits at
most ``CALL_SECONDS`` in total. If connecting takes longer, it goes on for the next caller.

No error of the SDK leaves this module, and neither does its text, which can quote what was sent."""

import asyncio
import base64
import os
import threading
from collections.abc import Awaitable, Callable, Coroutine, Mapping
from datetime import timedelta
from pathlib import Path
from typing import Any

from temporalio.api.errordetails.v1 import NamespaceNotFoundFailure
from temporalio.client import Client, WorkflowExecutionStatus, WorkflowQueryFailedError
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import TemporalError, WorkflowAlreadyStartedError
from temporalio.runtime import Runtime as SdkRuntime
from temporalio.runtime import TelemetryConfig
from temporalio.service import RetryConfig, RPCError, RPCStatusCode, TLSConfig
from temporalio.worker import Replayer

from flow_common import conf as engine_conf
from flow_core.domain.schema.definition import FlowDefinition
from flow_core.domain.semantics import trail
from flow_core.execution.runtime import (
    OpenStep,
    RunClosed,
    RunState,
    RuntimeMisconfigured,
    RuntimeUnavailable,
)
from flow_core.models import FlowRun, FlowSignal

from . import conf, limits, messages
from .codec import CodecError, data_converter

CALL_SECONDS = 1.0
QUERY_SECONDS = 2.0
CONNECT_SECONDS = 10.0
# No run has this id, because the ids of runs start with ``run:``.
_PROBE_ID = "probe"
# The caller repeats a call itself, from the row, and has no time to do it here.
_ONE_ATTEMPT = RetryConfig(max_retries=1)

_OPEN = {
    WorkflowExecutionStatus.RUNNING,
    WorkflowExecutionStatus.PAUSED,
    WorkflowExecutionStatus.CONTINUED_AS_NEW,
}
_CLOSED = {
    WorkflowExecutionStatus.COMPLETED,
    WorkflowExecutionStatus.FAILED,
    WorkflowExecutionStatus.CANCELED,
    WorkflowExecutionStatus.TERMINATED,
    WorkflowExecutionStatus.TIMED_OUT,
}

_EngineError = type[RuntimeUnavailable] | type[RunClosed] | type[RuntimeMisconfigured]

# What each answer means. Misconfigured is only what cannot get better by itself.
ERRORS: dict[RPCStatusCode, tuple[_EngineError, str]] = {
    RPCStatusCode.OK: (RuntimeUnavailable, "gave an answer that makes no sense"),
    RPCStatusCode.CANCELLED: (RuntimeUnavailable, "did not answer in time"),
    RPCStatusCode.UNKNOWN: (RuntimeUnavailable, "failed"),
    RPCStatusCode.INVALID_ARGUMENT: (RuntimeMisconfigured, "does not accept the request"),
    RPCStatusCode.DEADLINE_EXCEEDED: (RuntimeUnavailable, "did not answer in time"),
    # An unknown namespace has the same code. See ``_translated``.
    RPCStatusCode.NOT_FOUND: (RunClosed, "does not know the run"),
    RPCStatusCode.ALREADY_EXISTS: (RunClosed, "has ended the run already"),
    RPCStatusCode.PERMISSION_DENIED: (RuntimeMisconfigured, "does not allow the request"),
    # Too many requests.
    RPCStatusCode.RESOURCE_EXHAUSTED: (RuntimeUnavailable, "is overloaded"),
    # The namespace moves to another cluster, or a new workflow cannot answer a query yet.
    RPCStatusCode.FAILED_PRECONDITION: (RuntimeUnavailable, "is not ready for the request"),
    RPCStatusCode.ABORTED: (RuntimeUnavailable, "gave up the request"),
    RPCStatusCode.OUT_OF_RANGE: (RuntimeMisconfigured, "does not accept the request"),
    # A server that is too old, or no Temporal server at all.
    RPCStatusCode.UNIMPLEMENTED: (RuntimeMisconfigured, "does not know the request"),
    RPCStatusCode.INTERNAL: (RuntimeUnavailable, "failed"),
    RPCStatusCode.UNAVAILABLE: (RuntimeUnavailable, "cannot be reached"),
    RPCStatusCode.DATA_LOSS: (RuntimeMisconfigured, "has lost data of the run"),
    RPCStatusCode.UNAUTHENTICATED: (RuntimeMisconfigured, "does not accept our certificate"),
}

# What a call gets if the connection broke. ``UNKNOWN`` is one if the server refuses a certificate
# that has run out since.
_CONNECTION_LOST = (RPCStatusCode.UNAVAILABLE, RPCStatusCode.UNKNOWN)

# The SDK reports a failed connection only as text. These parts of it mean that a certificate or
# key was refused, by us or by the server ("alert"), or that the server refused who we are.
_REFUSED = ("InvalidCertificate", "AlertReceived", "received fatal alert", "KeyMismatch")
_REFUSED += ("PrivateKeyParseError", "CertificateParseError")
_REFUSED += ("code: PermissionDenied", "code: Unauthenticated")


class TemporalRuntime:
    """Implements ``flow_core.execution.runtime.RemoteRuntime`` for one cluster. Cheap to create: the
    connection belongs to the process. Raises ``RuntimeMisconfigured`` if an option or the
    encryption key is missing or wrong."""

    def __init__(self, name: str, options: Mapping[str, Any]) -> None:
        self.name = name
        self._cluster, self._queue_prefix = conf.read_options(name, options)

    def start(self, run: FlowRun) -> None:
        self._start(run)

    def signal(self, signal: FlowSignal) -> None:
        self._start(signal.run, messages.SIGNAL, self._built(_signal_message, signal))

    def cancel(self, run: FlowRun) -> None:
        self._start(run, messages.CANCEL)

    def describe(self, run: FlowRun) -> RunState:
        answer = self._call(
            lambda client: client.get_workflow_handle(_id(run)).query(
                messages.RUN_STATE,
                rpc_timeout=timedelta(seconds=QUERY_SECONDS),
            ),
            seconds=QUERY_SECONDS,
        )
        state = _run_state(answer)
        if state is None:  # for example from a newer worker, during a deploy
            raise RuntimeUnavailable(f"{self.name} gave a run state that cannot be read.")
        return state

    def is_open(self, run: FlowRun) -> bool:
        """False only if Temporal says so. A run that is taken for lost ends."""
        try:
            status = self._status(_id(run))
        except RunClosed:
            return False
        if status in _OPEN:
            return True
        if status in _CLOSED:
            return False
        raise RuntimeUnavailable(f"{self.name} gave a status that is not known.")

    def ping(self) -> None:
        """Asks for a run that does not exist. Unlike a health check, this needs the namespace
        and the right to read in it. It does not prove the right to start runs."""
        try:
            self._status(_PROBE_ID)
        except RunClosed:
            return

    def unsupported(self, definition: FlowDefinition) -> list[str]:
        return limits.unsupported(definition)

    def task_queue(self, name: str) -> str:
        return f"{self._queue_prefix}{name}"

    def replayer(self, workflows: list[type]) -> Replayer:
        """Replays histories of this cluster. They can be read only with its keys and under
        its namespace."""
        return Replayer(
            workflows=workflows,
            namespace=self._cluster.namespace,
            data_converter=data_converter(self._cluster.codec_keys),
        )

    async def connection(self) -> Client:
        """A connection of its own for a worker, in the event loop of the caller. It repeats
        failed calls, so that a worker does not lose the result of a step."""
        return await _connect(self.name, self._cluster, _process.sdk_runtime(), retry=None)

    def _start(self, run: FlowRun, signal: str | None = None, *arguments: Any) -> None:
        """Starts the workflow unless it runs already, and gives it the signal in the same call.
        So a signal, or a cancel, of a run whose start got lost still arrives."""
        run_input = self._built(_run_input, run)
        self._call(
            lambda client: client.start_workflow(
                messages.WORKFLOW,
                run_input,
                id=_id(run),
                task_queue=self.task_queue(messages.FLOW_QUEUE),
                id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
                id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
                start_signal=signal,
                start_signal_args=arguments,
                rpc_timeout=timedelta(seconds=CALL_SECONDS),
            )
        )

    def _status(self, workflow_id: str) -> WorkflowExecutionStatus | None:
        description = self._call(
            lambda client: client.get_workflow_handle(workflow_id).describe(
                rpc_timeout=timedelta(seconds=CALL_SECONDS)
            )
        )
        return description.status

    def _built(self, build: Callable[[Any], Any], row: FlowRun | FlowSignal) -> Any:
        try:
            return build(row)
        except ValueError:  # of pydantic, and its text quotes the row
            error = self._cannot_be_built()
        raise error

    def _cannot_be_built(self) -> RuntimeMisconfigured:
        return RuntimeMisconfigured(f"{self.name}: the message for the run cannot be built.")

    def _call(
        self, use: Callable[[Client], Awaitable[Any]], *, seconds: float = CALL_SECONDS
    ) -> Any:
        try:
            return _process.run(_process.use(self.name, self._cluster, use), seconds)
        except TimeoutError:
            error = RuntimeUnavailable(f"{self.name} did not answer within {seconds:g} seconds.")
        except (TemporalError, CodecError) as raised:
            error = _translated(self.name, raised)
        except ValueError:  # of pydantic, which turns the message into JSON only here
            error = self._cannot_be_built()
        # Not inside ``except``: the error of the SDK would stay attached to ours.
        raise error


def _id(run: FlowRun) -> str:
    return messages.workflow_id(str(run.pk))


def _run_input(run: FlowRun) -> messages.RunInput:
    definition = run.version.definition
    return messages.RunInput(
        run_id=str(run.pk),
        scope=run.scope,
        flow=run.flow.slug,
        definition=definition,
        input=run.input,
        vars=run.vars,
        start_step=run.detached_step or definition["start"],
        connector_queues=tuple(conf.get("CONNECTOR_QUEUES")),
        detached_step=run.detached_step,
        semantics_version=run.semantics_version,
        created_at=run.created_at,
        deadline_at=run.deadline_at,
        limits=messages.EngineLimits(
            max_items=engine_conf.get("MAX_ITEMS"),
            default_join_timeout_seconds=engine_conf.get("DEFAULT_JOIN_TIMEOUT_SECONDS"),
            max_wait_seconds=engine_conf.get("MAX_WAIT_SECONDS"),
        ),
    )


def _signal_message(signal: FlowSignal) -> messages.SignalMessage:
    return messages.SignalMessage(
        id=signal.pk,
        name=signal.name,
        payload=signal.payload,
        received_at=signal.received_at,
    )


def _run_state(answer: Any) -> RunState | None:
    """None if this release cannot read it. The reason is not told, as it can quote the answer."""
    try:
        state = messages.RunStateMessage.model_validate(answer)
        finished = trail.decode(base64.b64decode(state.trail, validate=True))
    except ValueError:  # also of pydantic, base64 and the trail
        return None
    return RunState(trail=finished, open=tuple(OpenStep(**dict(step)) for step in state.open))


# ------------------------------------------------------------------------------ errors


def _translated(name: str, error: TemporalError | CodecError) -> Exception:
    if isinstance(error, CodecError):  # its text never holds data
        return RuntimeMisconfigured(f"{name}: {error}")
    if isinstance(error, WorkflowAlreadyStartedError):
        return _error_for(name, RPCStatusCode.ALREADY_EXISTS)
    if isinstance(error, WorkflowQueryFailedError):
        return RuntimeUnavailable(f"{name}: the worker could not tell the state of the run.")
    if not isinstance(error, RPCError):
        return RuntimeUnavailable(f"{name} failed.")
    if error.status is RPCStatusCode.NOT_FOUND and _is_about_namespace(error):
        return RuntimeMisconfigured(f"{name} does not know the namespace. (NOT_FOUND)")
    return _error_for(name, error.status)


def _error_for(name: str, status: RPCStatusCode) -> Exception:
    kind, reason = ERRORS[status]
    return kind(f"{name} {reason}. ({status.name})")


def _is_about_namespace(error: RPCError) -> bool:
    """If it were taken for a missing run, every open run would count as lost."""
    kind = NamespaceNotFoundFailure.DESCRIPTOR
    return any(detail.Is(kind) for detail in error.grpc_status.details)


# -------------------------------------------------------------------------- connections


async def _connect(
    name: str, cluster: conf.Cluster, runtime: SdkRuntime, *, retry: RetryConfig | None
) -> Client:
    """Gives up after ``CONNECT_SECONDS``, which also closes a half open connection."""
    try:
        return await asyncio.wait_for(
            Client.connect(
                cluster.address,
                namespace=cluster.namespace,
                data_converter=data_converter(cluster.codec_keys),
                tls=_tls(cluster.tls),
                retry_config=retry,
                runtime=runtime,
            ),
            CONNECT_SECONDS,
        )
    except TimeoutError:
        error = RuntimeUnavailable(f"{name} cannot be reached: no answer to the connection.")
    except OSError as raised:
        error = RuntimeMisconfigured(f"{name}: a TLS file cannot be read: {raised.filename}")
    except ValueError:
        error = RuntimeMisconfigured(f"{name}: ADDRESS must look like host:port.")
    except RuntimeError as raised:
        if any(part in str(raised) for part in _REFUSED):
            error = RuntimeMisconfigured(f"{name}: a certificate, key or permission was refused.")
        else:
            error = RuntimeUnavailable(f"{name} cannot be reached.")
    raise error


def _tls(files: conf.TlsFiles | None) -> bool | TLSConfig:
    if files is None:
        return False
    return TLSConfig(
        client_cert=Path(files.cert).read_bytes(),
        client_private_key=Path(files.key).read_bytes(),
        server_root_ca_cert=Path(files.ca).read_bytes() if files.ca else None,
        domain=files.server_name or None,
    )


class _Process:
    """The event loop of this process and its connections. ``_connecting`` is used only in the
    loop, so it needs no lock."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._sdk_runtime: SdkRuntime | None = None
        self._connecting: dict[conf.Cluster, asyncio.Task[Client]] = {}

    def run(self, work: Coroutine[Any, Any, Any], seconds: float) -> Any:
        """Raises ``TimeoutError`` after that time, whatever the loop is doing."""
        future = asyncio.run_coroutine_threadsafe(work, self._running_loop())
        try:
            return future.result(seconds)
        finally:
            future.cancel()  # does nothing to a future that is done

    async def use(
        self, name: str, cluster: conf.Cluster, work: Callable[[Client], Awaitable[Any]]
    ) -> Any:
        connecting = self._connection(name, cluster)
        # Unlike awaiting the task, this does not cancel it when the caller runs out of time.
        await asyncio.wait([connecting])
        try:
            return await work(connecting.result())
        except RPCError as error:
            if error.status in _CONNECTION_LOST:
                # A new connection reads the certificates again, and says if one was refused.
                self._forget(cluster, connecting)
            raise

    def sdk_runtime(self) -> SdkRuntime:
        """Not the default one of the SDK, whose threads would be gone after a fork."""
        with self._lock:
            if self._sdk_runtime is None:
                self._sdk_runtime = SdkRuntime(telemetry=TelemetryConfig())
            return self._sdk_runtime

    def _connection(self, name: str, cluster: conf.Cluster) -> asyncio.Task[Client]:
        connecting = self._connecting.get(cluster)
        if connecting is None:
            connecting = asyncio.create_task(
                _connect(name, cluster, self.sdk_runtime(), retry=_ONE_ATTEMPT)
            )
            self._connecting[cluster] = connecting
            connecting.add_done_callback(lambda done: self._drop_failed(cluster, done))
        return connecting

    def _drop_failed(self, cluster: conf.Cluster, done: asyncio.Task[Client]) -> None:
        if done.cancelled() or done.exception():
            self._forget(cluster, done)

    def _forget(self, cluster: conf.Cluster, task: asyncio.Task[Client]) -> None:
        if self._connecting.get(cluster) is task:
            del self._connecting[cluster]

    def _running_loop(self) -> asyncio.AbstractEventLoop:
        with self._lock:
            if self._loop is None:
                self._loop = asyncio.new_event_loop()
                threading.Thread(
                    target=self._loop.run_forever, name="flow-temporal", daemon=True
                ).start()
            return self._loop


_process = _Process()
_of_parents: list[_Process] = []


def _after_fork() -> None:
    """The child starts anew. It keeps what it inherited, because closing that would wait for
    threads that exist only in the parent."""
    global _process
    _of_parents.append(_process)
    _process = _Process()


os.register_at_fork(after_in_child=_after_fork)
