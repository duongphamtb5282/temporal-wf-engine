"""The connection to Temporal and the port in front of it (AD-1, AD-4, AD-39)."""

import asyncio
import base64
import os
import ssl
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
from google.protobuf.any_pb2 import Any as AnyMessage
from temporalio import workflow
from temporalio.api.common.v1 import GrpcStatus
from temporalio.api.errordetails.v1 import NamespaceNotFoundFailure, NotFoundFailure
from temporalio.client import Client, WorkflowExecutionStatus, WorkflowQueryFailedError
from temporalio.converter import WorkflowSerializationContext
from temporalio.exceptions import ApplicationError, TemporalError
from temporalio.service import RPCError, RPCStatusCode
from temporalio.worker import Worker

from rule_engine.models import FlowRun, FlowSignal
from rule_engine.runtime import (
    OpenStep,
    RunClosed,
    RunState,
    RuntimeMisconfigured,
    RuntimeUnavailable,
)
from rule_engine.semantics import trail
from rule_engine_temporal import client as client_module
from rule_engine_temporal import conf, messages
from rule_engine_temporal.client import ERRORS, TemporalRuntime
from rule_engine_temporal.codec import CodecError, data_converter

from .temporal_server import Door, free_port, running_server

NAME = "temporal:eu-1"
CODEC_KEY = base64.b64encode(bytes(range(32))).decode()
SECRET = "4711-secret-value"
NO_ANSWER = f"{NAME} did not answer within 1 seconds."
FINISHED = trail.Trail(steps=(trail.Step("a", "SUCCEEDED", at_ms=5),))
WAITING = {
    "input": {"fields": [{"name": "order_id", "type": "string"}]},
    "start": "wait",
    "steps": {
        "wait": {"type": "await_signal", "signal": "go", "next": "done"},
        "done": {"type": "end", "outcome": "ok"},
    },
}


@workflow.defn(name=messages.WORKFLOW, sandboxed=False)
class DummyFlowRun:
    """Remembers what it got. The signal ``go`` ends it, and ``fail`` makes it fail."""

    def __init__(self):
        self.given = None
        self.signals = []
        self.cancels = 0

    @workflow.run
    async def run(self, given: messages.RunInput) -> dict:
        self.given = given
        await workflow.wait_condition(lambda: self.cancels or self._has("go") or self._has("fail"))
        if self._has("fail"):
            raise ApplicationError(f"failed with {SECRET}", SECRET)
        return {"seen": SECRET}

    def _has(self, name):
        return any(signal.name == name for signal in self.signals)

    @workflow.signal(name=messages.SIGNAL)
    def deliver(self, signal: messages.SignalMessage) -> None:
        self.signals.append(signal)

    @workflow.signal(name=messages.CANCEL)
    def cancel(self) -> None:
        self.cancels += 1

    @workflow.query(name=messages.RUN_STATE)
    def state(self) -> messages.RunStateMessage:
        if self._has("unreadable"):
            return messages.RunStateMessage(trail=base64.b64encode(b"\xff" + b"x").decode())
        if self._has("broken"):
            raise ValueError(SECRET)
        return messages.RunStateMessage(
            trail=base64.b64encode(trail.encode(FINISHED)).decode(),
            open=(messages.OpenStepMessage(step="wait", status="WAITING", since_ms=7),),
        )

    @workflow.query
    def seen(self) -> dict:
        return {
            "given": self.given.model_dump(mode="json"),
            "signals": [signal.model_dump(mode="json") for signal in self.signals],
            "cancels": self.cancels,
        }


# ---------------------------------------------------------------------------- fixtures


@pytest.fixture(scope="session")
def server():
    with running_server() as address:
        yield address


@pytest.fixture(autouse=True)
def codec_key(settings):
    settings.RULE_ENGINE_TEMPORAL_CODEC_KEYS = [CODEC_KEY]


@pytest.fixture
def connect_to():
    def make(address, **options):
        given = {"ADDRESS": address, "NAMESPACE": "default", "TLS": False, **options}
        return TemporalRuntime(NAME, given)

    return make


@pytest.fixture
def runtime(server, connect_to, request):
    """With queues of its own, so that no worker of another test takes its work."""
    return connect_to(server, TASK_QUEUE_PREFIX=f"{request.node.name[:60]}-{time.time_ns()}-")


@pytest.fixture
def worker(runtime):
    """Runs the dummy workflow in a thread, with the connection a real worker gets."""
    ready, stop = threading.Event(), None
    problems = []

    async def work():
        nonlocal stop
        loop, done = asyncio.get_running_loop(), asyncio.Event()
        stop = lambda: loop.call_soon_threadsafe(done.set)  # noqa: E731
        queue = runtime.task_queue(messages.FLOW_QUEUE)
        async with Worker(await runtime.connection(), task_queue=queue, workflows=[DummyFlowRun]):
            ready.set()
            await done.wait()

    def main():
        try:
            asyncio.run(work())
        except Exception as error:
            problems.append(error)
            ready.set()

    thread = threading.Thread(target=main)
    thread.start()
    assert ready.wait(20)
    assert problems == []
    yield
    stop()
    thread.join(20)
    assert not thread.is_alive()


@pytest.fixture
def run(make_flow, start):
    return start(make_flow(WAITING), {"order_id": SECRET})


@pytest.fixture
def save_signal():
    def save(run, name="go", **payload):
        return FlowSignal.objects.create(run=run, name=name, payload=payload, dedupe_key=name)

    return save


@pytest.fixture
def ask(server):
    """Asks the server with a client of the test, so that nothing of the code under test helps."""

    def go(use, *, converter=True, namespace="default"):
        async def main():
            extra = {"data_converter": data_converter(conf.codec_keys())} if converter else {}
            return await use(await Client.connect(server, namespace=namespace, **extra))

        return asyncio.run(main())

    return go


@pytest.fixture
def seen(ask):
    def go(run):
        return ask(lambda client: client.get_workflow_handle(f"run:{run.pk}").query("seen"))

    return go


@pytest.fixture
def history(ask):
    def go(run):
        async def fetch(client):
            return await client.get_workflow_handle(f"run:{run.pk}").fetch_history()

        return ask(fetch, converter=False)

    return go


def wait_until_closed(runtime, run):
    for _ in range(100):
        if not runtime.is_open(run):
            return
        time.sleep(0.05)
    raise AssertionError("The workflow is still open.")


# ------------------------------------------------------------------- start, signal, cancel


def test_start_gives_the_workflow_everything_it_needs(runtime, worker, run, seen, settings):
    settings.RULE_ENGINE_MAX_ITEMS = 17
    settings.RULE_ENGINE_MAX_WAIT_SECONDS = 18
    settings.RULE_ENGINE_DEFAULT_JOIN_TIMEOUT_SECONDS = 19

    runtime.start(run)

    assert seen(run) == {
        "given": messages.RunInput(
            run_id=str(run.pk),
            scope=run.scope,
            flow=run.flow.slug,
            definition=run.version.definition,
            input={"order_id": SECRET},
            vars={},
            start_step="wait",
            detached_step="",
            semantics_version=run.semantics_version,
            created_at=run.created_at,
            deadline_at=run.deadline_at,
            limits=messages.EngineLimits(
                max_items=17, max_wait_seconds=18, default_join_timeout_seconds=19
            ),
        ).model_dump(mode="json"),
        "signals": [],
        "cancels": 0,
    }


def test_a_child_starts_at_its_detached_step_with_the_variables_of_the_parent(
    runtime, worker, run, seen
):
    FlowRun.objects.filter(pk=run.pk).update(detached_step="done", vars={"a": 1})
    run.refresh_from_db()

    runtime.start(run)

    given = seen(run)["given"]
    assert (given["start_step"], given["detached_step"], given["vars"]) == (
        "done",
        "done",
        {"a": 1},
    )


def test_how_the_workflow_is_started(runtime, run, history):
    runtime.start(run)

    started = history(run).events[0].workflow_execution_started_event_attributes
    assert started.workflow_type.name == "FlowRun"
    assert started.task_queue.name == runtime.task_queue("flow")
    # The test server writes ten years when a start names no limit.
    assert started.workflow_execution_timeout.ToTimedelta() == timedelta(days=3650)
    assert started.workflow_run_timeout.ToTimedelta() == timedelta(days=3650)
    assert dict(started.memo.fields) == {}
    assert dict(started.search_attributes.indexed_fields) == {}


def test_a_second_start_changes_nothing(runtime, run, history):
    runtime.start(run)
    before = history(run)

    runtime.start(run)

    assert history(run).run_id == before.run_id
    assert len(history(run).events) == len(before.events)


def test_a_signal_arrives(runtime, worker, run, seen, save_signal):
    runtime.start(run)
    signal = save_signal(run, "other", order=SECRET)

    runtime.signal(signal)

    assert seen(run)["signals"] == [
        messages.SignalMessage(
            id=signal.pk, name="other", payload={"order": SECRET}, received_at=signal.received_at
        ).model_dump(mode="json")
    ]


def test_a_signal_starts_a_run_whose_start_got_lost(runtime, worker, run, seen, save_signal):
    signal = save_signal(run, "other")

    runtime.signal(signal)
    runtime.start(run)

    found = seen(run)
    assert found["given"]["run_id"] == str(run.pk)
    assert [each["id"] for each in found["signals"]] == [signal.pk]


def test_a_cancel_starts_a_run_whose_start_got_lost(runtime, worker, run, history):
    runtime.cancel(run)
    wait_until_closed(runtime, run)

    signals = [
        event.workflow_execution_signaled_event_attributes.signal_name
        for event in history(run).events
        if event.HasField("workflow_execution_signaled_event_attributes")
    ]
    assert signals == ["cancel"]


@pytest.mark.parametrize("call", ["start", "signal", "cancel"])
def test_a_run_that_has_ended_is_never_started_again(
    runtime, worker, run, history, save_signal, call
):
    signal = save_signal(run)
    runtime.signal(signal)
    wait_until_closed(runtime, run)
    before = history(run)

    with pytest.raises(RunClosed) as error:
        getattr(runtime, call)(signal if call == "signal" else run)

    assert str(error.value) == f"{NAME} has ended the run already. (ALREADY_EXISTS)"
    assert history(run).run_id == before.run_id
    assert len(history(run).events) == len(before.events)


def test_a_run_belongs_to_the_configured_namespace(server, connect_to, run, ask):
    connect_to(server, NAMESPACE="engine-eu").start(run)

    async def given(client):
        """Each payload is bound to the namespace, so this reads it as a worker there would."""
        found = await client.get_workflow_handle(f"run:{run.pk}").fetch_history()
        started = found.events[0].workflow_execution_started_event_attributes
        place = WorkflowSerializationContext(
            namespace=client.namespace, workflow_id=f"run:{run.pk}"
        )
        converter = client.data_converter.with_context(place)
        return await converter.decode(started.input.payloads, [messages.RunInput])

    assert [each.run_id for each in ask(given, namespace="engine-eu")] == [str(run.pk)]
    with pytest.raises(RPCError) as error:
        ask(given, namespace="default")
    assert error.value.status is RPCStatusCode.NOT_FOUND


def test_every_call_names_the_configured_namespace(connect_to, run, monkeypatch):
    connected = []

    async def connect(address, **options):
        connected.append((address, options["namespace"]))
        raise RuntimeError("no server")

    monkeypatch.setattr(client_module.Client, "connect", connect)
    monkeypatch.setattr(client_module, "_process", client_module._Process())
    runtime = connect_to("temporal.example.com:7233", NAMESPACE="engine-eu")

    with pytest.raises(RuntimeUnavailable):
        runtime.ping()
    with pytest.raises(RuntimeUnavailable):
        asyncio.run(runtime.connection())

    assert connected == [("temporal.example.com:7233", "engine-eu")] * 2


def test_no_value_can_be_read_in_the_history(runtime, worker, run, history, save_signal):
    runtime.signal(save_signal(run, "fail", order=SECRET))
    wait_until_closed(runtime, run)

    stored = history(run).to_json()
    assert "EVENT_TYPE_WORKFLOW_EXECUTION_FAILED" in stored
    events = b"".join(event.SerializeToString() for event in history(run).events)
    assert SECRET.encode() not in events
    assert b"order_id" not in events


# ------------------------------------------------------------------ describe, is_open, ping


def test_describe_gives_the_state(runtime, worker, run):
    runtime.start(run)

    assert runtime.describe(run) == RunState(
        trail=FINISHED, open=(OpenStep(step="wait", status="WAITING", since_ms=7),)
    )


def test_describe_without_a_worker_ends_after_two_seconds(runtime, run):
    runtime.start(run)
    began = time.monotonic()

    with pytest.raises(RuntimeUnavailable):
        runtime.describe(run)

    assert 1.5 < time.monotonic() - began < 3


@pytest.mark.parametrize(
    ("signal", "message"),
    [
        ("unreadable", f"{NAME} gave a run state that cannot be read."),
        ("broken", f"{NAME}: the worker could not tell the state of the run."),
    ],
)
def test_an_answer_that_is_none(runtime, worker, run, seen, save_signal, signal, message):
    runtime.signal(save_signal(run, signal))
    seen(run)  # the test server hides why a query failed that came with the first task

    with pytest.raises(RuntimeUnavailable) as error:
        runtime.describe(run)

    assert str(error.value) == message


def test_is_open(runtime, worker, run, save_signal):
    assert runtime.is_open(run) is False  # nobody knows it

    runtime.start(run)
    assert runtime.is_open(run) is True

    runtime.signal(save_signal(run))
    wait_until_closed(runtime, run)


def test_ping(runtime):
    assert runtime.ping() is None


@pytest.mark.parametrize("call", ["start", "cancel", "describe", "is_open"])
def test_a_server_that_is_down(connect_to, run, call):
    runtime = connect_to(f"127.0.0.1:{free_port()}")

    with pytest.raises(RuntimeUnavailable) as error:
        getattr(runtime, call)(run)

    assert str(error.value) == f"{NAME} cannot be reached."


# ------------------------------------------------------------------------------- errors


@pytest.fixture
def answers(monkeypatch, connect_to):
    """A runtime whose every call ends with this error or status."""

    class Handle:
        def __init__(self, answer):
            self.answer = answer

        async def describe(self, **kwargs):
            if isinstance(self.answer, Exception):
                raise self.answer
            return type("Description", (), {"status": self.answer})

        async def query(self, *args, **kwargs):
            raise self.answer

    class FakeClient:
        def __init__(self, answer):
            self.answer = answer

        async def start_workflow(self, *args, **kwargs):
            raise self.answer

        def get_workflow_handle(self, workflow_id):
            return Handle(self.answer)

    def use(answer):
        async def connect(*args, **kwargs):
            return FakeClient(answer)

        monkeypatch.setattr(client_module, "_connect", connect)
        monkeypatch.setattr(client_module, "_process", client_module._Process())
        return connect_to("temporal.example.com:7233")

    return use


def rpc_error(status, *details):
    packed = []
    for detail in details:
        packed.append(AnyMessage())
        packed[-1].Pack(detail)
    raw = GrpcStatus(code=int(status), message=SECRET, details=packed).SerializeToString()
    return RPCError(f"text with {SECRET}", status, raw)


MEANING = {
    "OK": RuntimeUnavailable,
    "CANCELLED": RuntimeUnavailable,
    "UNKNOWN": RuntimeUnavailable,
    "INVALID_ARGUMENT": RuntimeMisconfigured,
    "DEADLINE_EXCEEDED": RuntimeUnavailable,
    "NOT_FOUND": RunClosed,
    "ALREADY_EXISTS": RunClosed,
    "PERMISSION_DENIED": RuntimeMisconfigured,
    "RESOURCE_EXHAUSTED": RuntimeUnavailable,
    "FAILED_PRECONDITION": RuntimeUnavailable,
    "ABORTED": RuntimeUnavailable,
    "OUT_OF_RANGE": RuntimeMisconfigured,
    "UNIMPLEMENTED": RuntimeMisconfigured,
    "INTERNAL": RuntimeUnavailable,
    "UNAVAILABLE": RuntimeUnavailable,
    "DATA_LOSS": RuntimeMisconfigured,
    "UNAUTHENTICATED": RuntimeMisconfigured,
}


@pytest.mark.parametrize("status", list(RPCStatusCode), ids=lambda status: status.name)
def test_every_status_has_one_meaning(answers, run, status):
    with pytest.raises(MEANING[status.name]) as error:
        answers(rpc_error(status)).start(run)

    assert str(error.value) == f"{NAME} {ERRORS[status][1]}. ({status.name})"
    # The error of the SDK is not attached either, or a log would show its text.
    assert (error.value.__cause__, error.value.__context__) == (None, None)


@pytest.mark.parametrize(
    ("_case", "change"),
    [
        ("cannot be built", {"input": [SECRET]}),
        ("cannot be written", {"input": {"order_id": f"{SECRET}\ud800"}}),
    ],
)
def test_a_run_that_cannot_be_sent(runtime, run, _case, change):
    """Its row was written past the service. The error of pydantic would quote the value."""
    for name, value in change.items():
        setattr(run, name, value)

    with pytest.raises(RuntimeMisconfigured) as error:
        runtime.start(run)

    assert str(error.value) == f"{NAME}: the message for the run cannot be built."
    assert (error.value.__cause__, error.value.__context__) == (None, None)


def test_a_signal_that_cannot_be_sent(runtime, run, save_signal):
    signal = save_signal(run)
    signal.payload = [SECRET]

    with pytest.raises(RuntimeMisconfigured) as error:
        runtime.signal(signal)

    assert str(error.value) == f"{NAME}: the message for the run cannot be built."
    assert (error.value.__cause__, error.value.__context__) == (None, None)


@pytest.mark.parametrize("call", ["start", "cancel", "describe", "is_open"])
def test_an_unknown_namespace_is_not_a_missing_run(answers, run, call):
    runtime = answers(rpc_error(RPCStatusCode.NOT_FOUND, NamespaceNotFoundFailure(namespace="x")))

    with pytest.raises(RuntimeMisconfigured) as error:
        getattr(runtime, call)(run)

    assert str(error.value) == f"{NAME} does not know the namespace. (NOT_FOUND)"


def test_ping_with_an_unknown_namespace(answers):
    runtime = answers(rpc_error(RPCStatusCode.NOT_FOUND, NamespaceNotFoundFailure(namespace="x")))

    with pytest.raises(RuntimeMisconfigured):
        runtime.ping()


def test_a_missing_run_as_a_real_server_says_it(answers, run):
    runtime = answers(rpc_error(RPCStatusCode.NOT_FOUND, NotFoundFailure()))

    assert runtime.is_open(run) is False
    assert runtime.ping() is None


@pytest.mark.parametrize(
    ("raised", "kind", "message"),
    [
        (TemporalError(SECRET), RuntimeUnavailable, f"{NAME} failed."),
        (
            WorkflowQueryFailedError(SECRET),
            RuntimeUnavailable,
            f"{NAME}: the worker could not tell the state of the run.",
        ),
        (TimeoutError(SECRET), RuntimeUnavailable, f"{NAME} did not answer within 2 seconds."),
        (
            CodecError("A payload is damaged."),
            RuntimeMisconfigured,
            f"{NAME}: A payload is damaged.",
        ),
    ],
    ids=lambda value: type(value).__name__,
)
def test_other_errors(answers, run, raised, kind, message):
    with pytest.raises(kind) as error:
        answers(raised).describe(run)

    assert str(error.value) == message
    assert (error.value.__cause__, error.value.__context__) == (None, None)


OPEN = {"RUNNING", "PAUSED", "CONTINUED_AS_NEW"}


@pytest.mark.parametrize("status", list(WorkflowExecutionStatus), ids=lambda status: status.name)
def test_is_open_for_every_status(answers, run, status):
    assert answers(status).is_open(run) is (status.name in OPEN)


def test_a_status_that_is_not_known_does_not_mean_closed(answers, run):
    with pytest.raises(RuntimeUnavailable) as error:
        answers(None).is_open(run)

    assert str(error.value) == f"{NAME} gave a status that is not known."


# ------------------------------------------------------------------------- the connection


def test_a_silent_server_costs_one_second_and_one_connection(connect_to, request):
    door = Door()
    request.addfinalizer(door.close)
    runtime = connect_to(door.address)

    def ping(_):
        began = time.monotonic()
        with pytest.raises(RuntimeUnavailable) as error:
            runtime.ping()
        return str(error.value), time.monotonic() - began

    with ThreadPoolExecutor(5) as pool:
        results = list(pool.map(ping, range(5)))
    results.append(ping(None))

    assert {message for message, _ in results} == {NO_ANSWER}
    assert max(seconds for _, seconds in results) < 1.5
    assert door.accepted == 1


def test_a_connection_that_fails_is_closed(connect_to, request, monkeypatch):
    monkeypatch.setattr(client_module, "CONNECT_SECONDS", 0.3)
    door = Door()
    request.addfinalizer(door.close)

    for _ in range(3):
        with pytest.raises(RuntimeUnavailable) as error:
            connect_to(door.address).ping()
        assert str(error.value) == f"{NAME} cannot be reached: no answer to the connection."

    assert door.accepted == 3
    for _ in range(3):
        assert door.closed_by_client.acquire(timeout=5)


def test_a_slow_connection_is_there_for_a_later_call(server, connect_to, request):
    door = Door(server, delay=1.5)
    request.addfinalizer(door.close)
    runtime = connect_to(door.address)

    with pytest.raises(RuntimeUnavailable) as error:
        runtime.ping()
    assert str(error.value) == NO_ANSWER
    time.sleep(1)
    runtime.ping()

    assert door.accepted == 1


def test_equal_runtimes_share_one_connection(server, connect_to, request):
    door = Door(server)
    request.addfinalizer(door.close)

    for _ in range(3):
        connect_to(door.address).ping()

    assert door.accepted == 1


def test_calls_work_again_after_an_outage(server, connect_to, request):
    door = Door(server)
    request.addfinalizer(door.close)
    runtime = connect_to(door.address)
    runtime.ping()

    door.target = f"127.0.0.1:{free_port()}"
    door.cut()
    with pytest.raises(RuntimeUnavailable):
        runtime.ping()
        runtime.ping()  # the first may still find the old connection
    door.target = server

    for _ in range(20):
        try:
            runtime.ping()
            return
        except RuntimeUnavailable:
            time.sleep(0.1)
    raise AssertionError("The connection does not come back.")


FORK = """
import os, sys, threading
import django
django.setup()
from rule_engine_temporal.client import TemporalRuntime

runtime = TemporalRuntime("temporal:x", {
    "ADDRESS": sys.argv[1], "NAMESPACE": "default", "TLS": False})
runtime.ping()
child = os.fork()
runtime.ping()
if child:
    _, status = os.waitpid(child, 0)
    runtime.ping()
    print("parent", os.waitstatus_to_exitcode(status))
else:
    print("child", threading.active_count(), flush=True)
"""


def test_after_a_fork_parent_and_child_both_work(server):
    """Both end in the normal way, so this also shows that nothing hangs or crashes then."""
    root = Path(__file__).parent.parent
    code = f"from django.conf import settings\n{FORK}".replace(
        "django.setup()",
        f"django.setup()\nsettings.RULE_ENGINE_TEMPORAL_CODEC_KEYS = [{CODEC_KEY!r}]",
    )
    result = subprocess.run(
        [sys.executable, "-W", "ignore", "-c", code, server],
        capture_output=True,
        text=True,
        cwd=root,
        env={**os.environ, "DJANGO_SETTINGS_MODULE": "tests.settings", "PYTHONPATH": str(root)},
        timeout=60,
    )

    assert (result.stdout, result.returncode) == ("child 2\nparent 0\n", 0), result.stderr


# ---------------------------------------------------------------------------------- TLS


def make_certificate(name, issuer=None):
    key = ec.generate_private_key(ec.SECP256R1())
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)])
    now = datetime.now(UTC)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer[0].subject if issuer else subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(days=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=issuer is None, path_length=None), critical=True)
        .add_extension(x509.SubjectAlternativeName([x509.DNSName(name)]), critical=False)
        .sign(issuer[1] if issuer else key, hashes.SHA256())
    )
    return certificate, key


@pytest.fixture
def certificates(tmp_path):
    """``files(name)`` gives the paths of a certificate and its key."""
    authority, stranger = make_certificate("authority"), make_certificate("stranger")
    made = {
        "authority": authority,
        "stranger": stranger,
        "server": make_certificate("temporal.test", authority),
        "client": make_certificate("client", authority),
        "intruder": make_certificate("client", stranger),
    }
    for name, (certificate, key) in made.items():
        pem = serialization.Encoding.PEM
        (tmp_path / f"{name}.crt").write_bytes(certificate.public_bytes(pem))
        (tmp_path / f"{name}.key").write_bytes(
            key.private_bytes(pem, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
        )
    return lambda name: (str(tmp_path / f"{name}.crt"), str(tmp_path / f"{name}.key"))


def server_context(certificates, *, trusts):
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(*certificates("server"))
    context.load_verify_locations(certificates(trusts)[0])
    context.verify_mode = ssl.CERT_REQUIRED
    context.set_alpn_protocols(["h2"])
    return context


@pytest.fixture
def tls_door(server, certificates, request):
    """In front of the server, and asks for a client certificate of ``authority``."""
    door = Door(server, tls=server_context(certificates, trusts="authority"))
    request.addfinalizer(door.close)
    return door


def tls_options(certificates, client="client", authority="authority", **extra):
    cert, key = certificates(client)
    return {
        "CERT": cert,
        "KEY": key,
        "CA": certificates(authority)[0],
        "SERVER_NAME": "temporal.test",
        **extra,
    }


def test_both_sides_show_a_certificate(tls_door, certificates, connect_to):
    connect_to(tls_door.address, TLS=tls_options(certificates)).ping()


def test_tls_paths_can_come_from_the_setting(tls_door, certificates, settings):
    settings.RULE_ENGINE_TEMPORAL_TLS = tls_options(certificates)

    TemporalRuntime(NAME, {"ADDRESS": tls_door.address, "NAMESPACE": "default"}).ping()


@pytest.mark.parametrize(
    ("_case", "changes"),
    [
        ("we do not trust the server", {"authority": "stranger"}),
        ("the server has another name", {"SERVER_NAME": "other.test"}),
        ("the server refuses us", {"client": "intruder"}),
    ],
)
def test_a_refused_certificate_needs_a_person(tls_door, certificates, connect_to, _case, changes):
    runtime = connect_to(tls_door.address, TLS=tls_options(certificates, **changes))

    with pytest.raises(RuntimeMisconfigured) as error:
        runtime.ping()

    assert str(error.value) == f"{NAME}: a certificate, key or permission was refused."


def test_a_key_that_is_not_one(tls_door, certificates, connect_to):
    options = tls_options(certificates)

    with pytest.raises(RuntimeMisconfigured) as error:
        connect_to(tls_door.address, TLS={**options, "KEY": options["CERT"]}).ping()

    assert str(error.value) == f"{NAME}: a certificate, key or permission was refused."


def test_a_missing_file_is_named(certificates, connect_to):
    options = tls_options(certificates, CA="/nowhere/ca.crt")

    with pytest.raises(RuntimeMisconfigured) as error:
        connect_to("temporal.example.com:7233", TLS=options).ping()

    assert str(error.value) == f"{NAME}: a TLS file cannot be read: /nowhere/ca.crt"


def test_renewed_certificates_are_read_without_a_restart(
    tls_door, certificates, connect_to, tmp_path
):
    """The server stops accepting the old certificate, and the files hold a new one by then."""
    runtime = connect_to(tls_door.address, TLS=tls_options(certificates))
    runtime.ping()
    for suffix in ("crt", "key"):
        (tmp_path / f"client.{suffix}").write_bytes((tmp_path / f"intruder.{suffix}").read_bytes())
    tls_door.tls = server_context(certificates, trusts="stranger")

    tls_door.cut()

    for _ in range(20):
        try:
            runtime.ping()
            return
        except RuntimeUnavailable:
            time.sleep(0.05)
    raise AssertionError("The new certificate is not used.")


# ------------------------------------------------------------------------------- options


GOOD = {"ADDRESS": "temporal.example.com:7233", "NAMESPACE": "prod", "TLS": False}
TLS_NEEDED = f"{NAME}: TLS must have the paths CERT and KEY. False turns it off, for development."


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"ADDRESS": ""}, f"{NAME}: ADDRESS is missing."),
        ({"NAMESPACE": None}, f"{NAME}: NAMESPACE is missing."),
        ({"ADDRESS": 5}, f"{NAME}: ADDRESS must be text."),
        ({"NAMESPACE": 5}, f"{NAME}: NAMESPACE must be text."),
        ({"TASK_QUEUE_PREFIX": None}, f"{NAME}: TASK_QUEUE_PREFIX must be text."),
        (
            {"ADDRESS": "https://temporal.example.com:7233"},
            f"{NAME}: ADDRESS must look like host:port.",
        ),
        ({"ADRESS": "x"}, f"{NAME}: unknown options: ADRESS"),
        ({"TLS": None}, TLS_NEEDED),
        ({"TLS": True}, TLS_NEEDED),
        ({"TLS": {"CERT": "a"}}, f"{NAME}: TLS needs both CERT and KEY."),
        ({"TLS": {"CERT": "a", "KEY": "b", "ca": "c"}}, f"{NAME}: unknown options in TLS: ca"),
    ],
)
def test_wrong_options_are_refused(changes, message):
    with pytest.raises(RuntimeMisconfigured) as error:
        TemporalRuntime(NAME, {**GOOD, **changes})

    assert str(error.value) == message


def test_tls_is_not_left_out_by_accident():
    with pytest.raises(RuntimeMisconfigured) as error:
        TemporalRuntime(NAME, {"ADDRESS": GOOD["ADDRESS"], "NAMESPACE": "prod"})

    assert str(error.value) == TLS_NEEDED


def test_an_address_that_is_none(connect_to):
    with pytest.raises(RuntimeMisconfigured) as error:
        connect_to("not an address").ping()

    assert str(error.value) == f"{NAME}: ADDRESS must look like host:port."


def test_no_key_no_runtime(settings):
    settings.RULE_ENGINE_TEMPORAL_CODEC_KEYS = []

    with pytest.raises(RuntimeMisconfigured) as error:
        TemporalRuntime(NAME, GOOD)

    assert str(error.value) == (
        "RULE_ENGINE_TEMPORAL_CODEC_KEYS is not set. Make a key with: openssl rand -base64 32"
    )


def test_keys_do_not_show_in_a_printed_runtime():
    runtime = TemporalRuntime(NAME, GOOD)

    assert repr(bytes(range(32))) not in repr(vars(runtime))


def test_prefix_of_the_queues(settings):
    assert TemporalRuntime(NAME, GOOD).task_queue("flow") == "flow"
    settings.RULE_ENGINE_TEMPORAL_TASK_QUEUE_PREFIX = "blue-"
    assert TemporalRuntime(NAME, GOOD).task_queue("flow") == "blue-flow"
    given = {**GOOD, "TASK_QUEUE_PREFIX": "green-"}
    assert TemporalRuntime(NAME, given).task_queue("flow") == "green-flow"


def test_unsupported_asks_the_limits():
    from rule_engine.schema.definition import parse_definition

    slow = {
        "type": "request",
        "connector": "shop",
        "kind": "rest",
        "method": "GET",
        "path": "/api/x",
        "timeout_seconds": 51,
        "next": "done",
    }
    done = {"type": "end", "outcome": "ok"}
    definition = parse_definition({"start": "a", "steps": {"a": slow, "done": done}})

    [reason] = TemporalRuntime(NAME, GOOD).unsupported(definition)
    assert reason.startswith("steps.a: its limit of 51 seconds is above 50 seconds.")
