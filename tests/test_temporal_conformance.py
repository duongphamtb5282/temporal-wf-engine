"""The scenarios of the conformance suite on Temporal, with the real activities (AD-14, TMP-08).

Scenarios of ``semantics_version`` 1 are left out: no flow on Temporal was published with it."""

from collections import deque
from types import SimpleNamespace

import pytest
from django.test import override_settings

from flow_common import tracing
from flow_core.audit import seal as audit
from flow_core.execution import service
from flow_core.models import FlowAudit, FlowRun, StepKind, StepStatus

from . import hooks
from .conformance.harness import (
    Cancel,
    Result,
    Signal,
    StillWaiting,
    Wait,
    _by_branch,
    _describe,
    _effects,
    assert_same,
)
from .conformance.scenarios import SCENARIOS
from .conftest import PRINCIPAL
from .fakes import FakeSender
from .temporal_live import NAME, Live
from .temporal_server import TEST_SERVER

pytestmark = pytest.mark.django_db(transaction=True)


@pytest.fixture(scope="module")
def server():
    if not TEST_SERVER.exists():
        pytest.skip(f"Temporal's test server is not at {TEST_SERVER}. Set TEMPORAL_TEST_SERVER.")
    live = Live(str(TEST_SERVER))
    yield live
    live.close()


@pytest.fixture
def live(server, settings, monkeypatch):
    server.configure(settings, monkeypatch)
    with server.workers():
        yield server


@pytest.fixture
def make_live_flow(make_flow, live):
    def make(definition, **kwargs):
        return service.save_settings(make_flow(definition, **kwargs), runtime=NAME)

    return make


def run_on_temporal(live, flow, scenario) -> Result:
    hooks.SENT_MESSAGES.clear()
    FakeSender.routes = {f"/api/{path}": deque(items) for path, items in scenario.responses.items()}
    events, spans = [], []
    hooks_on = override_settings(
        FLOW_EVENT_SINK=lambda name, run_pk: events.append((name, run_pk)),
        FLOW_TRACE_EXPORTER=spans.append,
    )
    with hooks_on:
        # An inline run stays on the Postgres runtime (AD-10).
        run = service.start_run(
            flow.scope, flow.slug, scenario.input, principal=PRINCIPAL, mode="async"
        )
        for event in scenario.before:
            _apply(live, run, event)
        live.settle(run)
        for event in scenario.then:
            before = _finished_steps(live, run) if isinstance(event, StillWaiting) else None
            _apply(live, run, event)
            live.settle(run)
            if isinstance(event, StillWaiting):
                assert _finished_steps(live, run) == before, f"took a step within {event}"
    run.refresh_from_db()
    return _result(run, events, spans)


def _apply(live, run, event) -> None:
    if isinstance(event, (Wait, StillWaiting)):
        live.advance(event.seconds)
    elif isinstance(event, Cancel):
        service.cancel_run(run.scope, run.pk, principal=hooks.OPERATOR)
    else:
        assert isinstance(event, Signal)
        service.send_signal(run.scope, run.pk, event.name, event.payload, principal=PRINCIPAL)


def _finished_steps(live, run):
    from flow_core.execution import runtime

    return runtime.get_remote(NAME).describe(run).trail.steps


def _result(run: FlowRun, events, spans) -> Result:
    steps = audit.read_trail(FlowAudit.objects.get(run_id=run.pk)).steps
    placed = [
        SimpleNamespace(row=step, place=f"{step.branch}/{step.step}" if step.branch else step.step)
        for step in steps
    ]
    places = {
        tracing.span_id(
            run.pk, each.row.branch, each.row.step, each.row.kind, each.row.attempt
        ): each.place
        for each in placed
    }
    return Result(
        status=run.status,
        outcome=run.outcome,
        output=run.output,
        error_code=run.error_code,
        steps=_by_branch(each.place for each in placed if each.row.kind == StepKind.FORWARD),
        undone=tuple(
            each.place
            for each in placed
            if each.row.kind == StepKind.COMPENSATION and each.row.status == StepStatus.SUCCEEDED
        ),
        events=tuple(name for name, _ in events),
        spans=_by_branch(_describe(span, places) for span in spans),
        effects=_effects(),
    )


@pytest.mark.parametrize(
    "scenario",
    [
        pytest.param(scenario, id=scenario.name)
        for scenario in SCENARIOS
        if 2 in scenario.semantics_versions
    ],
)
def test_scenario(scenario, live, connector, make_live_flow):
    flow = make_live_flow(scenario.definition)

    result = run_on_temporal(live, flow, scenario)

    assert_same(result, scenario.expected)


# ------------------------------------------------------------- differences that AD-14 permits


def _wait_flow():
    return {
        "start": "wait",
        "steps": {
            "wait": {"type": "await_signal", "signal": "go", "next": "done"},
            "done": {"type": "end", "outcome": "ok"},
        },
    }


def test_a_waiting_run_is_running_and_nobody_claims_it(live, make_live_flow, start):
    run = start(make_live_flow(_wait_flow()))

    live.settle(run)

    assert (run.status, run.claim_epoch) == ("RUNNING", 0)


# --------------------------------------------------------------------------------- failures


def _reserve_flow():
    return {
        "start": "a",
        "steps": {
            "a": {
                "type": "action",
                "action": "test.reserve",
                "with": {"sku": "A1", "quantity": 1},
                "compensate": {
                    "type": "action",
                    "action": "test.release",
                    "with": {"reservation_id": "res-A1"},
                },
                "next": "wait",
            },
            "wait": {"type": "await_signal", "signal": "go", "next": "done"},
            "done": {"type": "end", "outcome": "ok"},
        },
    }


def test_a_revoked_principal_stops_the_next_step_and_the_undo_still_runs(
    live, make_live_flow, start, settings
):
    flow = _reserve_flow()
    flow["steps"]["wait"]["next"] = "b"
    flow["steps"]["b"] = {**flow["steps"]["a"], "next": "done"}
    run = start(make_live_flow(flow))
    live.settle(run)
    settings.FLOW_PRINCIPAL_LOADER = lambda kind, id: None  # noqa: A006

    service.send_signal(run.scope, run.pk, "go", {}, principal=PRINCIPAL)
    live.settle(run)

    assert (run.status, run.error_code) == ("COMPENSATED", "PRINCIPAL_REVOKED")


# ----------------------------------------------------------------------------- stored values


def test_no_value_of_a_run_is_readable_in_its_history(live, make_live_flow, start):
    secret = "marker-input-7f3a9c"
    definition = {**_wait_flow(), "input": {"fields": [{"name": "note", "type": "string"}]}}
    definition["steps"]["wait"]["payload"] = {"fields": [{"name": "said", "type": "string"}]}
    flow = make_live_flow(definition)
    run = start(flow, {"note": secret})
    live.settle(run)
    service.send_signal(
        run.scope, run.pk, "go", {"said": "marker-signal-2b1d"}, principal=PRINCIPAL
    )
    live.settle(run)

    stored = live.history_bytes(run)

    assert run.status == "SUCCEEDED"
    assert secret.encode() not in stored
    assert b"marker-signal-2b1d" not in stored


# --------------------------------------------------------------------------------- run graph


def test_the_graph_follows_a_run_on_temporal(live, make_live_flow, start, client):
    run = start(make_live_flow(_wait_flow()))
    live.settle(run)

    def graph():
        path = f"/flows/runs/{run.pk}/graph/"
        body = client.get(path, HTTP_AUTHORIZATION="Bearer staff").json()
        return body["run"]["live"], [node["status"] for node in body["nodes"]]

    assert graph() == (True, ["WAITING", "NOT_STARTED"])
    service.send_signal(run.scope, run.pk, "go", {}, principal=PRINCIPAL)
    live.settle(run)
    assert graph() == (True, ["SUCCEEDED", "SUCCEEDED"])
