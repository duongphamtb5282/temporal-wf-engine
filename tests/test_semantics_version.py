"""A version keeps the behaviour it was published with (AD-13)."""

import pytest

from flow_common.errors import ImmutableVersionError
from flow_core.domain.semantics import versions
from flow_core.execution import service
from flow_core.models import FlowRun, FlowVersion, RunStatus, StepKind, VersionStatus

from . import hooks
from .fakes import FakeSender, json_response
from .second_person import publish, publish_draft

SIMPLE = {"start": "e", "steps": {"e": {"type": "end", "outcome": "ok"}}}


def test_version_and_run_keep_the_number_they_started_with(make_flow, start, monkeypatch):
    monkeypatch.setattr(versions, "LATEST", 1)
    flow = make_flow(SIMPLE)
    old_version, old_run = flow.active_version, start(flow)

    monkeypatch.setattr(versions, "LATEST", 2)
    new_version = publish(flow, SIMPLE)
    new_run = start(flow)

    old_version.refresh_from_db()
    old_run.refresh_from_db()
    assert (old_version.semantics_version, old_run.semantics_version) == (1, 1)
    assert (new_version.semantics_version, new_run.semantics_version) == (2, 2)
    assert new_run.version_id == new_version.pk


def test_run_takes_the_number_of_its_version_not_the_newest(make_flow, start, monkeypatch):
    monkeypatch.setattr(versions, "LATEST", 1)
    flow = make_flow(SIMPLE)
    monkeypatch.setattr(versions, "LATEST", 2)

    assert start(flow).semantics_version == 1


def test_versions_published_now_have_the_second_number(make_flow, start):
    flow = make_flow(SIMPLE)

    assert (flow.active_version.semantics_version, start(flow).semantics_version) == (2, 2)


def test_version_set_back_to_draft_keeps_its_number(make_flow, monkeypatch):
    monkeypatch.setattr(versions, "LATEST", 1)
    version = make_flow(SIMPLE).active_version
    monkeypatch.setattr(versions, "LATEST", 2)
    version.status = VersionStatus.DRAFT
    version.save()

    publish_draft(version.flow)

    version.refresh_from_db()
    assert (version.status, version.semantics_version) == (VersionStatus.PUBLISHED, 1)


def test_detached_run_has_the_number_of_its_parent(make_flow, start, settle, monkeypatch):
    monkeypatch.setattr(versions, "LATEST", 7)
    flow = make_flow(
        {
            "start": "aside",
            "steps": {
                "aside": {
                    "type": "action",
                    "action": "test.reserve",
                    "with": {"sku": "a", "quantity": 1},
                    "detach": True,
                    "next": "e",
                },
                "e": {"type": "end", "outcome": "ok"},
            },
        }
    )
    run = start(flow)
    settle()

    assert FlowRun.objects.get(parent_run=run).semantics_version == 7


@pytest.mark.parametrize("change", [FlowVersion.save, service.publish_version])
def test_number_of_a_published_version_cannot_change(make_flow, change):
    version = make_flow(SIMPLE).active_version
    published_with = version.semantics_version
    version.semantics_version = published_with + 1

    with pytest.raises(ImmutableVersionError):
        change(version)

    version.refresh_from_db()
    assert version.semantics_version == published_with


def test_publishing_an_older_version_again_keeps_its_number(make_flow, monkeypatch):
    monkeypatch.setattr(versions, "LATEST", 1)
    flow = make_flow(SIMPLE)
    old = flow.active_version
    monkeypatch.setattr(versions, "LATEST", 2)
    publish(flow, SIMPLE)
    old.refresh_from_db()

    service.publish_version(old)

    flow.refresh_from_db()
    assert flow.active_version_id == old.pk
    assert flow.active_version.semantics_version == 1


def _call(next_step, **extra):
    return {
        "type": "request",
        "connector": "shop",
        "kind": "rest",
        "method": "GET",
        "path": "/api/x",
        "retry": {"max_attempts": 2, "initial_delay_seconds": 10, "jitter": 0},
        "next": next_step,
        **extra,
    }


def _reserve(sku, next_step):
    return {
        "type": "action",
        "action": "test.reserve",
        "with": {"sku": sku, "quantity": 1},
        "compensate": {
            "type": "request",
            "connector": "shop",
            "kind": "rest",
            "method": "POST",
            "path": f"/api/undo/{sku}",
            "retry": {"max_attempts": 3, "initial_delay_seconds": 10, "jitter": 0},
        },
        "next": next_step,
    }


OPEN_RUN = {
    "output": {"v": "$.vars.v"},
    "start": "first",
    "steps": {
        "first": _reserve("a", "second"),
        "second": _reserve("b", "wait"),
        "wait": {
            "type": "await_signal",
            "signal": "go",
            "send_permission": "",
            "next": "call",
        },
        "call": _call("done", save={"v": "$.response.body.v"}),
        "done": {"type": "end", "outcome": "ok"},
    },
}
DOWN, OK = json_response(503, {}), json_response(200, {"v": 1})


@pytest.fixture
def open_runs(connector, make_flow, start, settle, principal):
    """Runs stopped at four different places, by name."""

    def create():
        flow = make_flow(OPEN_RUN)

        def signal(run):
            service.send_signal(run.scope, run.pk, "go", {}, principal=principal)

        waiting, retrying, undoing = start(flow), start(flow), start(flow)
        settle()
        signal(retrying)
        FakeSender.push(DOWN)
        settle()
        service.cancel_run(undoing.scope, undoing.pk, principal=hooks.OPERATOR)
        FakeSender.push(DOWN)
        settle()
        pending = start(flow)
        runs = {"pending": pending, "waiting": waiting, "retrying": retrying, "undoing": undoing}
        for run in runs.values():
            run.refresh_from_db()
        assert {name: run.status for name, run in runs.items()} == {
            "pending": RunStatus.PENDING,
            "waiting": RunStatus.WAITING,
            "retrying": RunStatus.WAITING,
            "undoing": RunStatus.COMPENSATING,
        }
        return runs

    def finish(runs, time_travel):
        FakeSender.default = OK
        time_travel(11)
        settle()
        signal_to = [runs["pending"], runs["waiting"]]
        for run in signal_to:
            service.send_signal(run.scope, run.pk, "go", {}, principal=principal)
        settle()
        return {name: _ending(run) for name, run in runs.items()}

    return create, finish


def _ending(run):
    run.refresh_from_db()
    undone = run.steps.filter(kind=StepKind.COMPENSATION).order_by("pk")
    return (
        run.status,
        run.outcome,
        run.output,
        run.error_code,
        list(undone.values_list("step_key", "attempt", "status")),
    )
