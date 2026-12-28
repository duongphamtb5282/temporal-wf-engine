from datetime import timedelta
from importlib.util import find_spec
from urllib.parse import urlsplit

import pytest
from django.core.cache import cache

from flow_common import clock
from flow_common.principal import Principal
from flow_core.execution import runtime, service
from flow_core.models import FlowVersion
from flow_integrations.secrets import set_secret
from flow_legacy.scheduler import run_until_idle

from . import actions
from .fakes import FakeSender
from .flows import with_declared_undo
from .runtimes import REMOTE, FakeRuntime
from .second_person import publish

if find_spec("temporalio") is None:  # an optional extra, which the engine must not need
    collect_ignore_glob = ["test_temporal_*.py", "test_semantics_sandbox.py"]

SCOPE = "acme"
PRINCIPAL = Principal(kind="user", id="7", permissions=frozenset({"flows.run"}))


class WorkerDied(Exception):
    """Nothing in the engine handles it, so the run stays as it is, like after a crash."""


@pytest.fixture(autouse=True)
def _reset():
    FakeSender.reset()
    actions.CALLS.clear()
    cache.clear()
    yield


@pytest.fixture
def scope():
    return SCOPE


@pytest.fixture
def principal():
    return PRINCIPAL


@pytest.fixture
def time_travel(monkeypatch):
    """Stop the engine clock, and move it forward without sleeping. It moves only when told to,
    so a slow machine cannot make a wait run out."""
    state = {"now": clock.now()}

    monkeypatch.setattr(clock, "now", lambda: state["now"])

    def advance(seconds):
        state["now"] += timedelta(seconds=seconds)

    return advance


@pytest.fixture
def all_clocks(time_travel, monkeypatch):
    """The columns that Django fills in follow the stopped clock too, so times are exact."""
    monkeypatch.setattr("django.utils.timezone.now", lambda: clock.now())
    return time_travel


@pytest.fixture
def connector(db):
    set_secret(SCOPE, "shop-token", "s3cret")
    return service.save_connector(
        SCOPE,
        "shop",
        base_url="https://shop.example.com",
        allowed_methods=["GET", "POST", "DELETE"],
        allowed_path_prefixes=["/api/"],
        auth_profiles={
            "default": {"type": "bearer", "token_ref": "shop-token"},
            "open": {"type": "none"},
        },
    )


@pytest.fixture
def remote(settings, monkeypatch):
    """A runtime besides ``postgres``, under the name ``REMOTE``. See ``FakeRuntime``."""
    settings.FLOW_RUNTIMES = {REMOTE: {"CLASS": "tests.runtimes.FakeRuntime"}}
    fake = FakeRuntime(REMOTE, {})
    monkeypatch.setattr(runtime, "_remote", {REMOTE: fake})
    return fake


@pytest.fixture
def make_remote_flow(make_flow, remote):
    """Like ``make_flow``, but new asynchronous runs go to ``remote``."""

    def make(definition, **kwargs):
        return service.save_settings(make_flow(definition, **kwargs), runtime=REMOTE)

    return make


@pytest.fixture
def approval_off(settings):
    """Authors publish alone. For tests of ``publish_version`` itself."""
    settings.FLOW_REQUIRE_APPROVAL = False


@pytest.fixture
def make_flow(db):
    counter = {"n": 0}

    def make(definition, *, slug=None, run_permission="flows.run", semantics_version=None):
        """Steps that do not say how they are undone get ``"undo": "none"``.

        ``semantics_version`` makes a flow that was published when that was the newest."""
        counter["n"] += 1
        flow = service.create_flow(
            SCOPE, slug or f"flow-{counter['n']}", run_permission=run_permission
        )
        version = publish(flow, with_declared_undo(definition))
        if semantics_version is not None:
            FlowVersion.objects.filter(pk=version.pk).update(semantics_version=semantics_version)
        flow.refresh_from_db()
        return flow

    return make


@pytest.fixture
def start(db):
    def go(flow, input=None, **kwargs):  # noqa: A002
        kwargs.setdefault("principal", PRINCIPAL)
        return service.start_run(SCOPE, flow.slug, input or {}, **kwargs)

    return go


@pytest.fixture
def settle():
    def go():
        run_until_idle()

    return go


@pytest.fixture
def run_flow(make_flow, start, settle):
    """Start a flow, work on it until it waits or ends, and return the run."""

    def go(definition, **kwargs):
        run = start(make_flow(definition, **kwargs))
        settle()
        run.refresh_from_db()
        return run

    return go


@pytest.fixture
def on_send(monkeypatch):
    """Run something in the place of the first call, or the first one to ``path``. It gets the
    function that really sends."""
    real = FakeSender.send

    def use(action, *, path=None):
        def send(self, request):
            if path not in (None, urlsplit(request.url).path):
                return real(self, request)
            monkeypatch.setattr(FakeSender, "send", real)
            return action(lambda: real(self, request))

        monkeypatch.setattr(FakeSender, "send", send)

    return use


@pytest.fixture
def die(on_send):
    """The worker dies at its first call (to ``path``), before or after the service got it."""

    def use(*, reached, path=None):
        def action(send):
            if reached:
                send()
            raise WorkerDied

        on_send(action, path=path)

    return use


@pytest.fixture(scope="session")
def temporal():
    """Temporal's test server with workers, for all tests that need it."""
    pytest.importorskip("temporalio", reason="the SDK of Temporal is not installed")
    # Not at the top: the tests of the engine itself run without the SDK (AD-39).
    from .temporal_server import TEST_SERVER
    from .temporal_world import Temporal

    if not TEST_SERVER.exists():
        pytest.skip("no Temporal test server: set TEMPORAL_TEST_SERVER to its path")
    running = Temporal(str(TEST_SERVER))
    yield running
    running.close()
