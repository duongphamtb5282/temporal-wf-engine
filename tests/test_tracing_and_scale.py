"""Trace context across steps, commit fusion, and batch claiming of due work."""

import threading
from urllib.parse import quote

import pytest
from django.db import connection, transaction
from django.test.utils import CaptureQueriesContext, override_settings

from rule_engine import tracing
from rule_engine.engine import service
from rule_engine.engine.runner import claim_due_runs
from rule_engine.errors import PublishError
from rule_engine.models import FlowRun, FlowSignal, FlowStepRun, RunStatus
from rule_engine.principal import Principal

from .fakes import FakeSender, json_response

TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
PARENT_SPAN = "00f067aa0ba902b7"
TRACEPARENT = f"00-{TRACE_ID}-{PARENT_SPAN}-01"
EXPORTED: list[dict] = []


def export_span(span):
    EXPORTED.append(span)


def failing_exporter(span):
    raise RuntimeError("exporter is down")


def _chain(length):
    steps = {}
    for index in range(length):
        following = f"s{index + 1}" if index + 1 < length else "done"
        steps[f"s{index}"] = {"type": "compute", "set": {"v": f"{index} + 1"}, "next": following}
    steps["done"] = {"type": "end", "outcome": "ok"}
    return {"input": {"fields": []}, "output": {"v": "$.vars.v"}, "start": "s0", "steps": steps}


def _call_flow(retry=None):
    step = {
        "type": "request",
        "connector": "shop",
        "kind": "rest",
        "method": "GET",
        "path": "/api/ping",
        "idempotent": True,
        "next": "done",
    }
    if retry:
        step["retry"] = retry
    return {
        "input": {"fields": []},
        "output": {},
        "start": "call",
        "steps": {"call": step, "done": {"type": "end", "outcome": "ok"}},
    }


def test_valid_traceparent_sets_trace_and_parent_span(connector, make_flow, start):
    flow = make_flow(_chain(2))

    run = start(flow, {}, traceparent=TRACEPARENT)

    assert run.trace_id == TRACE_ID
    assert run.parent_span_id == PARENT_SPAN
    assert run.request_ref == ""


@pytest.mark.parametrize(
    ("_case", "traceparent"),
    [
        ("malformed", "not-a-header"),
        ("zero_trace_id", f"00-{'0' * 32}-{PARENT_SPAN}-01"),
        ("zero_span_id", f"00-{TRACE_ID}-{'0' * 16}-01"),
        ("empty", ""),
    ],
)
def test_invalid_traceparent_gets_a_new_trace_and_keeps_the_request_id(
    connector, make_flow, start, _case, traceparent
):
    flow = make_flow(_chain(2))

    run = start(flow, {}, traceparent=traceparent, trace_id="req-42")

    assert tracing.is_trace_id(run.trace_id) is True
    assert run.trace_id != TRACE_ID
    assert run.parent_span_id == ""
    assert run.request_ref == "req-42"


def test_request_sends_traceparent_with_the_attempt_span(connector, make_flow, start, settle):
    flow = make_flow(_call_flow(retry={"max_attempts": 2, "initial_delay_seconds": 0, "jitter": 0}))
    FakeSender.push(json_response(503, {}))
    FakeSender.push(json_response(200, {}))

    run = start(flow, {}, traceparent=TRACEPARENT)
    settle()

    sent = [call.headers["traceparent"] for call in FakeSender.calls]
    expected = [
        tracing.format_traceparent(
            TRACE_ID, tracing.span_id(run.pk, "", "call", "FORWARD", attempt)
        )
        for attempt in (1, 2)
    ]
    assert sent == expected
    assert sent[0] != sent[1]


def test_step_rows_record_start_time_worker_and_span(connector, make_flow, start):
    flow = make_flow(_chain(3))

    run = start(flow, {})

    rows = list(FlowStepRun.objects.filter(run=run))
    assert [row.step_key for row in rows] == ["s0", "s1", "s2", "done"]
    assert {row.claimed_by for row in rows} == {tracing.WORKER}
    assert all(row.started_at is not None for row in rows)


def test_signal_records_its_sender(connector, make_flow, start):
    approver = Principal(kind="user", id="9", permissions=frozenset({"flows.run", "flows.approve"}))
    flow = make_flow(
        {
            "input": {"fields": []},
            "output": {},
            "start": "wait",
            "steps": {
                "wait": {
                    "type": "await_signal",
                    "signal": "approval",
                    "payload": {"fields": []},
                    "send_permission": "flows.approve",
                    "next": "done",
                },
                "done": {"type": "end", "outcome": "ok"},
            },
        }
    )
    run = start(flow, {}, mode="async")
    service.send_signal("acme", run.pk, "approval", {}, principal=approver)

    signal = FlowSignal.objects.get(run=run)
    assert (signal.sender_kind, signal.sender_id) == ("user", "9")


@pytest.mark.django_db(transaction=True)
@override_settings(RULE_ENGINE_TRACE_EXPORTER="tests.test_tracing_and_scale.export_span")
def test_exporter_receives_one_span_per_step_without_values(connector, make_flow, start):
    EXPORTED.clear()
    flow = make_flow(_chain(3))

    run = start(flow, {}, traceparent=TRACEPARENT)

    steps = [span for span in EXPORTED if span["kind"] != tracing.RUN_KIND]
    assert [span["step"] for span in steps] == ["s0", "s1", "s2", "done"]
    assert {span["trace_id"] for span in EXPORTED} == {TRACE_ID}
    assert {span["parent_span_id"] for span in steps} == {tracing.run_span_id(run.pk)}
    assert EXPORTED[0]["span_id"] == tracing.span_id(run.pk, "", "s0", "FORWARD", 1)
    assert set(EXPORTED[0]) == {
        "trace_id",
        "span_id",
        "parent_span_id",
        "flow",
        "version",
        "step",
        "kind",
        "attempt",
        "status",
        "error_code",
        "http_status",
        "started_at",
        "duration_ms",
    }


@pytest.mark.django_db(transaction=True)
@override_settings(RULE_ENGINE_TRACE_EXPORTER="tests.test_tracing_and_scale.failing_exporter")
def test_exporter_failure_does_not_fail_the_run(connector, make_flow, start):
    flow = make_flow(_chain(2))

    run = start(flow, {})

    assert run.status == RunStatus.SUCCEEDED


@pytest.mark.django_db(transaction=True)
def test_pure_steps_are_committed_together(connector, make_flow, start):
    flow = make_flow(_chain(8))
    start(flow, {})

    with CaptureQueriesContext(connection) as queries:
        run = start(flow, {})

    commits = [entry for entry in queries.captured_queries if entry["sql"] == "COMMIT"]
    rows = list(FlowStepRun.objects.filter(run=run).order_by("pk"))
    assert len(commits) == 2
    assert [row.step_key for row in rows] == [*(f"s{i}" for i in range(8)), "done"]
    assert run.status == RunStatus.SUCCEEDED
    assert run.output == {"v": 8}


def test_failing_pure_step_keeps_earlier_rows_in_order(connector, make_flow, start):
    definition = {
        "input": {"fields": []},
        "output": {},
        "start": "a",
        "steps": {
            "a": {"type": "compute", "set": {"x": "1 + 1"}, "next": "b"},
            "b": {"type": "compute", "set": {"y": "x / 0"}, "next": "done"},
            "done": {"type": "end", "outcome": "ok"},
        },
    }
    flow = make_flow(definition)

    run = start(flow, {})

    rows = list(FlowStepRun.objects.filter(run=run).order_by("pk"))
    assert [(row.step_key, row.status) for row in rows] == [("a", "SUCCEEDED"), ("b", "FAILED")]
    assert run.status == RunStatus.FAILED
    assert run.failed_step == "b"


def test_pure_steps_before_a_call_are_written_with_it(connector, make_flow, start, settle):
    definition = {
        "input": {"fields": []},
        "output": {},
        "start": "prep",
        "steps": {
            "prep": {"type": "compute", "set": {"q": "2 + 2"}, "next": "call"},
            "call": {
                "type": "request",
                "connector": "shop",
                "kind": "rest",
                "method": "GET",
                "path": "/api/ping",
                "next": "done",
            },
            "done": {"type": "end", "outcome": "ok"},
        },
    }
    flow = make_flow(definition)

    run = start(flow, {})
    settle()
    run.refresh_from_db()

    rows = list(FlowStepRun.objects.filter(run=run).order_by("pk"))
    assert [row.step_key for row in rows] == ["prep", "call", "done"]
    assert run.vars == {"q": 4}


def test_due_runs_are_claimed_oldest_first_and_only_once(connector, make_flow, start):
    flow = make_flow(_chain(2))
    runs = [start(flow, {}, mode="async") for _ in range(3)]

    first = claim_due_runs(2)
    second = claim_due_runs(5)

    assert [run.pk for run in first] == [run.pk for run in runs[:2]]
    assert [run.pk for run in second] == [runs[2].pk]
    assert {run.status for run in first + second} == {RunStatus.RUNNING}
    assert claim_due_runs(5) == []


@pytest.mark.django_db(transaction=True)
def test_batch_claim_skips_rows_another_worker_holds(connector, make_flow, start):
    flow = make_flow(_chain(2))
    runs = [start(flow, {}, mode="async") for _ in range(2)]
    held = runs[0].pk
    locked = threading.Event()
    release = threading.Event()
    errors = []

    def hold():
        try:
            with transaction.atomic():
                list(FlowRun.objects.select_for_update().filter(pk=held))
                locked.set()
                release.wait(timeout=10)
        except Exception as exc:  # noqa: BLE001 - reported through the assertion below
            errors.append(repr(exc))
        finally:
            connection.close()

    thread = threading.Thread(target=hold)
    thread.start()
    assert locked.wait(timeout=10) is True
    try:
        claimed = claim_due_runs(5)
    finally:
        release.set()
        thread.join()

    assert errors == []
    assert [run.pk for run in claimed] == [runs[1].pk]
    assert FlowRun.objects.get(pk=held).status == RunStatus.PENDING


def _get(client, url):
    return client.get(url, headers={"Authorization": "Bearer staff"})


def test_run_trace_endpoint_lists_steps_signals_and_children(client, connector, make_flow, start):
    flow = make_flow(_chain(2))
    run = start(flow, {}, traceparent=TRACEPARENT)

    body = _get(client, f"/flows/runs/{run.pk}/trace/").json()

    assert body["run"]["trace_id"] == TRACE_ID
    assert body["parent_span_id"] == PARENT_SPAN
    assert [step["step"] for step in body["steps"]] == ["s0", "s1", "done"]
    assert body["steps"][0]["span_id"] == tracing.span_id(run.pk, "", "s0", "FORWARD", 1)
    assert body["signals"] == []
    assert body["children"] == []


def test_trace_endpoint_returns_every_run_of_the_trace(client, connector, make_flow, start):
    first = start(make_flow(_chain(2)), {}, traceparent=TRACEPARENT)
    second = start(make_flow(_chain(3)), {}, traceparent=TRACEPARENT)
    start(make_flow(_chain(2)), {})

    body = _get(client, f"/flows/traces/{TRACE_ID}/").json()

    assert body["trace_id"] == TRACE_ID
    assert [item["id"] for item in body["runs"]] == [str(first.pk), str(second.pk)]


def test_trace_endpoint_rejects_a_malformed_id(client, db):
    response = _get(client, "/flows/traces/not-a-trace/")

    assert response.status_code == 404
    assert response.json()["error"]["message"] == "Trace not found."


def test_run_list_pages_by_time(client, connector, make_flow, start, monkeypatch):
    flow = make_flow(_chain(1))
    created = [start(flow, {}) for _ in range(3)]
    monkeypatch.setattr("rule_engine.authoring.RUN_LIST_LIMIT", 2)

    page = _get(client, "/flows/runs/").json()
    older = _get(client, f"/flows/runs/?before={quote(page['next_before'])}").json()

    assert [item["id"] for item in page["runs"]] == [str(created[2].pk), str(created[1].pk)]
    assert [item["id"] for item in older["runs"]] == [str(created[0].pk)]
    assert older["next_before"] is None


def test_traceparent_header_is_reserved_for_the_engine(connector, make_flow):
    definition = _call_flow()
    definition["steps"]["call"]["headers"] = {"traceparent": "00-abc-def-01"}

    with pytest.raises(PublishError) as error:
        make_flow(definition)

    assert error.value.args[0] == (
        "steps.call: header traceparent is set by the connector and cannot be used"
    )


def test_run_list_paging_does_not_skip_runs_created_at_the_same_instant(
    client, connector, make_flow, start, monkeypatch
):
    flow = make_flow(_chain(1))
    created = [start(flow, {}) for _ in range(3)]
    same_instant = created[0].created_at
    FlowRun.objects.filter(pk__in=[run.pk for run in created]).update(created_at=same_instant)
    monkeypatch.setattr("rule_engine.authoring.RUN_LIST_LIMIT", 1)

    seen = []
    cursor = ""
    for _ in range(4):
        page = _get(client, f"/flows/runs/?before={quote(cursor)}").json()
        seen.extend(item["id"] for item in page["runs"])
        cursor = page["next_before"]
        if cursor is None:
            break

    assert sorted(seen) == sorted(str(run.pk) for run in created)


@pytest.mark.django_db(transaction=True)
@override_settings(RULE_ENGINE_TRACE_EXPORTER="tests.test_tracing_and_scale.export_span")
def test_exporter_receives_one_root_span_for_the_run(connector, make_flow, start):
    EXPORTED.clear()
    flow = make_flow(_chain(2))

    run = start(flow, {}, traceparent=TRACEPARENT)

    root = [span for span in EXPORTED if span["kind"] == tracing.RUN_KIND]
    assert len(root) == 1
    assert root[0]["span_id"] == tracing.run_span_id(run.pk)
    assert root[0]["parent_span_id"] == PARENT_SPAN
    assert root[0]["trace_id"] == TRACE_ID
    assert root[0]["status"] == RunStatus.SUCCEEDED
    assert root[0]["flow"] == flow.slug
    assert root[0]["started_at"] == run.created_at
    assert EXPORTED[-1] is root[0]
