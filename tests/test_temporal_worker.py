"""The worker command (TMP-07)."""

import asyncio
import base64
import os
import signal
import subprocess
import sys

import pytest
from django.core.management import CommandError, call_command

from flow_core.execution.runtime import RuntimeMisconfigured
from flow_temporal import activities, calls, worker
from flow_temporal.client import TemporalRuntime

from .temporal_server import running_server

KEY = base64.b64encode(os.urandom(32)).decode()
NAME = "temporal:test"


@pytest.fixture(scope="module")
def server():
    with running_server() as address:
        yield address


@pytest.fixture
def configured(settings, monkeypatch):
    def configure(address="127.0.0.1:1", keys=(KEY,)):
        settings.FLOW_TEMPORAL_CODEC_KEYS = list(keys)
        settings.FLOW_SCOPE_RESOLVER = "flow_api.views.default_scope_resolver"
        settings.FLOW_RUNTIMES = {
            NAME: {
                "CLASS": "flow_temporal.client.TemporalRuntime",
                "ADDRESS": address,
                "NAMESPACE": "default",
                "TLS": False,
            }
        }
        monkeypatch.setattr("flow_core.execution.runtime._remote", {})

    return configure


@pytest.mark.parametrize(
    ("text", "queues"),
    [
        ("flow,effects,requests", ("flow", "effects", "requests")),
        (" requests.shop , flow,flow", ("requests.shop", "flow")),
    ],
)
def test_queues(text, queues):
    assert worker.parse_queues(text) == queues


@pytest.mark.parametrize("text", ["", "flows", "requests.", "effects.shop"])
def test_unknown_queue_is_refused(text):
    with pytest.raises(RuntimeMisconfigured, match="Unknown queues"):
        worker.parse_queues(text)


def test_each_queue_has_its_activities_and_as_many_slots_as_threads(configured, monkeypatch):
    configured()
    built = []
    monkeypatch.setattr(worker, "Worker", lambda client, **options: built.append(options))

    worker.build_workers(
        object(), worker.ready_runtime(), ("flow", "effects", "requests.shop"), threads=7
    )

    flow, effects, requests = built
    assert "activities" not in flow
    assert activities.send_request not in effects["activities"]
    assert len(effects["activities"]) == len(activities.ALL) - 1
    assert requests["activities"] == [activities.send_request, activities.run_compensation]
    assert effects["max_concurrent_activities"] == effects["activity_executor"]._max_workers == 7
    assert effects["graceful_shutdown_timeout"].total_seconds() == 75


def test_no_codec_key_no_worker(configured):
    configured(keys=())

    with pytest.raises(CommandError, match="FLOW_TEMPORAL_CODEC_KEYS"):
        call_command("flow_temporal_worker")


def test_scopes_of_the_host_need_a_way_to_bind_them(configured, settings):
    configured()
    settings.FLOW_SCOPE_RESOLVER = "tests.hooks.acme_scope"

    with pytest.raises(CommandError, match="FLOW_SCOPE_CONTEXT"):
        call_command("flow_temporal_worker")


@pytest.mark.parametrize("connector", ["shop", "other"])
def test_connector_with_a_queue_of_its_own(connector):
    from flow_core.domain.schema.definition import RequestStep

    step = RequestStep.model_validate(
        {
            "type": "request",
            "connector": connector,
            "kind": "rest",
            "method": "GET",
            "path": "/x",
            "next": "done",
        }
    )

    queue = calls.forward(step, hands_off=False, connector_queues=("shop",)).queue

    assert queue == ("requests.shop" if connector == "shop" else "requests")


def test_serve_stops_when_asked(configured, server):
    configured(server)

    async def serve_and_stop():
        stop = asyncio.Event()
        asyncio.get_running_loop().call_later(1, stop.set)
        async with asyncio.timeout(60):
            await worker.serve(
                worker.ready_runtime(), ("flow", "effects", "requests"), threads=2, stop=stop
            )

    asyncio.run(serve_and_stop())


def test_sigterm_ends_the_command_with_0(server, tmp_path):
    script = tmp_path / "run_worker.py"
    script.write_text(
        "import django\n"
        "from django.conf import settings\n"
        "from tests import settings as base\n"
        "values = {k: getattr(base, k) for k in dir(base) if k.isupper()}\n"
        "values['INSTALLED_APPS'] = [*base.INSTALLED_APPS]\n"
        f"values['FLOW_TEMPORAL_CODEC_KEYS'] = [{KEY!r}]\n"
        "values['FLOW_SCOPE_RESOLVER'] = 'flow_api.views.default_scope_resolver'\n"
        "values['FLOW_RUNTIMES'] = {'temporal:test': {'CLASS':"
        " 'flow_temporal.client.TemporalRuntime', 'ADDRESS': "
        f"{server!r}, 'NAMESPACE': 'default', 'TLS': False}}}}\n"
        "settings.configure(**values)\n"
        "django.setup()\n"
        "from django.core.management import call_command\n"
        "print('ready', flush=True)\n"
        "call_command('flow_temporal_worker')\n"
    )
    process = subprocess.Popen(
        [sys.executable, str(script)],
        env={**os.environ, "PYTHONPATH": os.getcwd()},
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert process.stdout.readline().strip() == "ready"
        with pytest.raises(subprocess.TimeoutExpired):
            process.wait(3)  # it serves
        process.send_signal(signal.SIGTERM)
        assert process.wait(90) == 0
    finally:
        process.kill()


def test_the_runtime_is_a_temporal_runtime(configured):
    configured()

    assert isinstance(worker.ready_runtime(), TemporalRuntime)
