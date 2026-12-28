"""The run graph: the published steps with the state of one run on them (TMP-10, ADR 0043,
``temporal-runtime.md`` section 4)."""

import pytest

from flow_core.domain.schema.definition import parse_definition
from flow_core.domain.semantics.trail import Branch, Step, Trail
from flow_core.execution import graph
from flow_core.execution.runtime import OpenStep, RunState, RuntimeUnavailable
from flow_core.models import FlowAudit, FlowRun

from .conftest import PRINCIPAL, SCOPE
from .flows import with_declared_undo

END = {"type": "end", "outcome": "ok"}


def _action(next_step="done", **extra):
    return {"type": "action", "action": "test.write", "next": next_step, **extra}


def _definition(steps, start="a"):
    return parse_definition(with_declared_undo({"start": start, "steps": steps}))


def _build(definition, *records, open_steps=(), branches=(), terminal=False, interrupted=False):
    way = Trail(steps=tuple(records), branches=tuple(branches))
    return graph.build(
        definition, way, tuple(open_steps), terminal=terminal, interrupted=interrupted
    )


def _nodes(built):
    return {node["id"]: node for node in built["nodes"]}


def _statuses(built):
    return {node["id"]: node["status"] for node in built["nodes"]}


def _taken(built):
    return {(e["from"], e["to"], e["kind"]) for e in built["edges"] if e["taken"]}


# ------------------------------------------------------------------------------- nodes


def test_a_step_that_never_started_is_not_started_and_skipped_once_the_run_has_ended():
    flow = _definition({"a": _action(), "done": END})

    assert _statuses(_build(flow)) == {"a": "NOT_STARTED", "done": "NOT_STARTED"}
    assert _statuses(_build(flow, terminal=True)) == {"a": "SKIPPED", "done": "SKIPPED"}


def test_a_node_shows_its_latest_attempt():
    flow = _definition({"a": _action(), "done": END})
    built = _build(
        flow,
        Step("a", "RETRYING", attempt=1, at_ms=0, error_code="HTTP_503"),
        Step("a", "SUCCEEDED", attempt=2, at_ms=1000, duration_ms=7, next_step="done"),
    )

    node = _nodes(built)["a"]

    assert (node["status"], node["attempts"], node["duration_ms"]) == ("SUCCEEDED", 2, 7)
    assert (node["at_ms"], node["error"]) == (1000, None)


def test_what_is_under_way_wins_over_what_was_recorded():
    flow = _definition({"a": _action(), "done": END})
    built = _build(
        flow,
        Step("a", "RETRYING", attempt=1, error_code="HTTP_503"),
        open_steps=[OpenStep("a", "RUNNING", attempt=2)],
    )

    node = _nodes(built)["a"]

    assert (node["status"], node["attempts"], node["duration_ms"]) == ("RUNNING", 2, None)


def test_a_failed_step_has_its_code_and_category():
    flow = _definition({"a": _action(), "done": END})
    failed = Step("a", "FAILED", error_code="HTTP_404", error_category="NOT_FOUND")

    node = _nodes(_build(flow, failed, terminal=True))["a"]

    assert node["error"] == {"code": "HTTP_404", "category": "NOT_FOUND"}


@pytest.mark.parametrize(("routed", "status"), [("late", "SUCCEEDED"), ("", "FAILED")])
def test_a_timed_out_wait_succeeded_only_if_on_timeout_routed_it(routed, status):
    flow = _definition(
        {
            "a": {
                "type": "await_signal",
                "signal": "go",
                "next": "done",
                "timeout_seconds": 60,
                "on_timeout": "late",
            },
            "late": _action(),
            "done": END,
        }
    )
    record = Step("a", "TIMED_OUT", next_step=routed, error_code="SIGNAL_TIMEOUT")

    assert _statuses(_build(flow, record))["a"] == status


def test_an_undo_is_shown_on_the_node_it_undoes():
    flow = _definition({"a": _action(), "done": END})
    built = _build(
        flow,
        Step("a", "SUCCEEDED", next_step="done"),
        Step("a", "SUCCEEDED", kind="COMPENSATION"),
        terminal=True,
    )

    node = _nodes(built)["a"]

    assert (node["status"], node["compensation"]) == ("SUCCEEDED", "SUCCEEDED")


def test_the_step_a_cancel_interrupted_is_cancelled_not_skipped():
    flow = _definition({"a": _action("b"), "b": _action(), "done": END})
    built = _build(flow, Step("a", "SUCCEEDED", next_step="b"), terminal=True, interrupted=True)

    assert _statuses(built) == {"a": "SUCCEEDED", "b": "CANCELLED", "done": "SKIPPED"}


# ------------------------------------------------------------------------------- forks


def _for_each():
    return _definition(
        {
            "a": {
                "type": "for_each",
                "items": "$.input.lines",
                "body": {"start": "body"},
                "item_var": "line",
                "max_items": 100,
                "concurrency": 1,
                "next": "done",
            },
            "body": _action("end_body"),
            "end_body": {"type": "branch_end"},
            "done": END,
        }
    )


def test_a_for_each_is_one_node_with_counts_of_its_items():
    statuses = ["SUCCEEDED", "SUCCEEDED", "FAILED", "RUNNING", "WAITING", "HELD", "CANCELLED"]
    branches = [Branch("a", str(index), status) for index, status in enumerate(statuses)]

    node = _nodes(_build(_for_each(), Step("a", "FORKED"), branches=branches))["a"]

    assert node["status"] == "RUNNING"
    assert node["items"] == {
        "total": 7,
        "succeeded": 2,
        "failed": 1,
        "running": 2,
        "held": 1,
        "cancelled": 1,
    }


@pytest.mark.parametrize(
    ("worst", "other", "shown"),
    [
        ("FAILED", "SUCCEEDED", "FAILED"),
        ("RETRYING", "SUCCEEDED", "RETRYING"),
        ("FAILED", "RETRYING", "FAILED"),
    ],
)
def test_a_step_inside_a_for_each_shows_the_worst_state_across_items(worst, other, shown):
    built = _build(
        _for_each(),
        Step("body", other, branch="a:0", next_step="end_body"),
        Step("body", worst, branch="a:1"),
    )

    assert _statuses(built)["body"] == shown


def test_the_step_a_cancelled_branch_stood_at_is_cancelled():
    built = _build(
        _for_each(),
        Step("a", "FAILED", error_code="BRANCH_FAILED"),
        branches=[Branch("a", "0", "CANCELLED")],
        terminal=True,
    )

    assert _statuses(built)["body"] == "CANCELLED"


# ------------------------------------------------------------------------------- edges


def test_edges_keep_their_kind_and_label():
    flow = _definition(
        {
            "a": {
                "type": "decision",
                "cases": [{"when": {"var": "x", "op": "eq", "value": 1}, "goto": "b"}],
                "default": "done",
            },
            "b": _action(on_error={"NOT_FOUND": "done"}),
            "done": END,
        }
    )

    edges = [(e["from"], e["to"], e["kind"], e["label"]) for e in _build(flow)["edges"]]

    assert edges == [
        ("a", "b", "case", "case 1"),
        ("a", "done", "default", None),
        ("b", "done", "next", None),
        ("b", "done", "on_error", "NOT_FOUND"),
    ]


def test_only_the_edge_that_was_recorded_is_taken_when_two_share_a_target():
    flow = _definition({"a": _action(on_error="done"), "done": END})

    failed = _build(flow, Step("a", "FAILED", next_step="done"))
    succeeded = _build(flow, Step("a", "SUCCEEDED", next_step="done"))

    assert _taken(failed) == {("a", "done", "on_error")}
    assert _taken(succeeded) == {("a", "done", "next")}


def test_the_edge_into_each_branch_that_ran_is_taken():
    flow = _definition(
        {
            "a": {
                "type": "parallel",
                "branches": {"left": {"start": "l"}, "right": {"start": "r"}},
                "join": {"policy": "all"},
                "next": "done",
            },
            "l": {"type": "branch_end"},
            "r": {"type": "branch_end"},
            "done": END,
        }
    )
    built = _build(flow, Step("a", "FORKED"), branches=[Branch("a", "left", "RUNNING")])

    assert _taken(built) == {("a", "l", "branch")}


# --------------------------------------------------------------------------------- api


def _get(client, path, token="staff", **headers):
    return client.get(f"/flows/{path}", HTTP_AUTHORIZATION=f"Bearer {token}", **headers)


def _wait_flow():
    return {
        "start": "wait",
        "steps": {"wait": {"type": "await_signal", "signal": "go", "next": "done"}, "done": END},
    }


@pytest.fixture
def remote_run(make_remote_flow, start):
    run = start(make_remote_flow(_wait_flow()), mode="async")
    FlowRun.objects.filter(pk=run.pk).update(status="RUNNING", runtime_ack_at=run.created_at)
    return run


def test_graph_of_an_open_run_on_temporal_comes_from_the_query(client, remote, remote_run):
    remote.state = RunState(Trail(), (OpenStep("wait", "WAITING"),))

    body = _get(client, f"runs/{remote_run.pk}/graph/").json()

    assert body["run"]["live"] is True
    assert body["run"]["runtime"] == remote_run.runtime
    assert [(n["id"], n["type"], n["status"]) for n in body["nodes"]] == [
        ("wait", "await_signal", "WAITING"),
        ("done", "end", "NOT_STARTED"),
    ]
    assert body["nodes"][0]["started_at"] is not None


def test_graph_says_that_it_is_not_live_if_no_worker_answers(client, remote, remote_run):
    remote.error = RuntimeUnavailable("no worker")

    response = _get(client, f"runs/{remote_run.pk}/graph/")

    assert response.status_code == 200
    assert response.json()["run"]["live"] is False


def test_graph_of_a_postgres_run_comes_from_its_rows_and_then_from_the_trail(
    client, make_flow, start, settle
):
    run = start(make_flow(_wait_flow()), mode="async")
    settle()

    open_graph = _get(client, f"runs/{run.pk}/graph/").json()

    assert open_graph["run"]["status"] == "WAITING"
    assert open_graph["nodes"][0]["status"] == "WAITING"


def test_graph_is_built_from_the_trail_when_the_run_row_is_gone(client, make_flow, start, settle):
    run = start(make_flow({"start": "done", "steps": {"done": END}}), mode="sync")
    assert FlowAudit.objects.filter(run_id=run.pk).exists()
    FlowRun.objects.filter(pk=run.pk).delete()

    body = _get(client, f"runs/{run.pk}/graph/").json()

    assert body["run"]["status"] == "SUCCEEDED"
    assert body["nodes"][0]["status"] == "SUCCEEDED"


def test_graph_answers_304_while_nothing_changed(client, remote, remote_run):
    first = _get(client, f"runs/{remote_run.pk}/graph/")

    again = _get(client, f"runs/{remote_run.pk}/graph/", HTTP_IF_NONE_MATCH=first["ETag"])
    remote.state = RunState(Trail(), (OpenStep("wait", "WAITING"),))
    changed = _get(client, f"runs/{remote_run.pk}/graph/", HTTP_IF_NONE_MATCH=first["ETag"])

    assert (again.status_code, changed.status_code) == (304, 200)
    assert again["ETag"] == first["ETag"] != changed["ETag"]


def test_graph_holds_no_variables_inputs_or_outputs(client, make_flow, start, settle):
    flow = make_flow(
        {
            "input": {"fields": [{"name": "note", "type": "string"}]},
            "output": {"note": "$.input.note"},
            "start": "done",
            "steps": {"done": END},
        }
    )
    run = start(flow, {"note": "marker-7f3a9c"}, mode="sync")

    assert b"marker-7f3a9c" not in _get(client, f"runs/{run.pk}/graph/").content


@pytest.mark.parametrize(
    ("token", "status"), [("staff", 200), ("operator", 200), ("viewer", 403), ("nobody", 401)]
)
def test_graph_needs_the_author_or_the_operate_permission(client, remote_run, token, status):
    assert _get(client, f"runs/{remote_run.pk}/graph/", token=token).status_code == status


def test_graph_of_another_scope_is_not_found(client, remote_run, settings):
    settings.FLOW_SCOPE_RESOLVER = "tests.hooks.other_scope"

    assert _get(client, f"runs/{remote_run.pk}/graph/").status_code == 404
    assert remote_run.scope == SCOPE


def test_items_of_a_for_each_come_in_pages(client, remote, make_remote_flow, start):
    flow = make_remote_flow(
        with_declared_undo(
            {
                "input": {"fields": [{"name": "lines", "type": "list"}]},
                "start": "a",
                "steps": {
                    "a": {
                        "type": "for_each",
                        "items": "$.input.lines",
                        "body": {"start": "end_body"},
                        "item_var": "line",
                        "max_items": 100,
                        "concurrency": 1,
                        "next": "done",
                    },
                    "end_body": {"type": "branch_end"},
                    "done": END,
                },
            }
        )
    )
    run = start(flow, {"lines": [1]}, mode="async", principal=PRINCIPAL)
    FlowRun.objects.filter(pk=run.pk).update(status="FORKED", runtime_ack_at=run.created_at)
    branches = tuple(Branch("a", str(index), "SUCCEEDED") for index in range(60))
    remote.state = RunState(Trail(branches=branches))

    first = _get(client, f"runs/{run.pk}/graph/a/items/").json()
    rest = _get(client, f"runs/{run.pk}/graph/a/items/?cursor={first['next_cursor']}").json()

    assert [item["name"] for item in first["items"]] == [str(i) for i in range(50)]
    assert [item["name"] for item in rest["items"]] == [str(i) for i in range(50, 60)]
    assert rest["next_cursor"] is None


@pytest.mark.parametrize("path", ["steps", "trace"])
def test_steps_and_trace_of_a_temporal_run_read_the_same_source(client, remote, remote_run, path):
    remote.state = RunState(
        Trail(steps=(Step("wait", "SUCCEEDED", at_ms=5, duration_ms=2, next_step="done"),))
    )

    rows = _get(client, f"runs/{remote_run.pk}/{path}/").json()["steps"]

    assert [(r["step"], r["status"], r["next"], r["claimed_by"]) for r in rows] == [
        ("wait", "SUCCEEDED", "done", "")
    ]
    assert rows[0]["span_id"] and rows[0]["started_at"]
