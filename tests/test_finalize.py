"""Every run ends in one place, in one transaction, once (AD-5, AD-34)."""

import ast
import threading
from pathlib import Path

import pytest
from django.db import connection
from django.test.utils import CaptureQueriesContext

from flow_common import events, tracing
from flow_core.execution import finalize
from flow_core.models import TERMINAL_RUN_STATUSES, FlowRun, RunStatus
from flow_legacy import runner

from .fakes import FakeSender, json_response
from .import_scan import ENGINE_PACKAGES

ROOT = Path(__file__).parent.parent
OK, REFUSED = json_response(200, {}), json_response(422, {})


def _post(path, **extra):
    return {
        "type": "request",
        "connector": "shop",
        "kind": "rest",
        "method": "POST",
        "path": path,
        **extra,
    }


UNDO = _post("/api/undo", retry={"max_attempts": 1})
FLOW = {
    "start": "first",
    "steps": {
        "first": _post("/api/first", next="second", compensate=UNDO),
        "second": _post("/api/second", next="done"),
        "done": {"type": "end", "outcome": "ok"},
    },
}
# What the service answers, how the run ends, the event and the error in the run's span.
ENDINGS = [
    ([OK, OK], RunStatus.SUCCEEDED, events.RUN_COMPLETED, ""),
    ([REFUSED], RunStatus.FAILED, events.RUN_COMPLETED, "HTTP_422"),
    ([OK, REFUSED, OK], RunStatus.COMPENSATED, events.RUN_COMPLETED, "HTTP_422"),
    (
        [OK, REFUSED, REFUSED],
        RunStatus.COMPENSATION_FAILED,
        events.RUN_COMPENSATION_FAILED,
        "HTTP_422",
    ),
]
every_ending = pytest.mark.parametrize(("answers", "status", "event", "error"), ENDINGS)


@pytest.fixture
def told(settings):
    """What the host was told: ``(event, run)`` and the spans of whole runs."""
    sent, spans = [], []
    settings.RULE_ENGINE_EVENT_SINK = lambda name, run_pk: sent.append((name, run_pk))
    settings.RULE_ENGINE_TRACE_EXPORTER = spans.append
    return sent, spans


@pytest.fixture
def claimed(connector, make_flow, start):
    """A run that a worker has just taken."""
    run = start(make_flow(FLOW))
    return runner._claim_run(run.pk)


@pytest.mark.django_db(transaction=True)
@every_ending
def test_host_is_told_once(
    connector, make_flow, start, settle, told, answers, status, event, error
):
    sent, spans = told
    FakeSender.queue.extend(answers)
    run = start(make_flow(FLOW))
    settle()
    settle()

    run.refresh_from_db()
    assert run.status == status
    assert sent == [(event, str(run.pk))]
    roots = [span for span in spans if span["span_id"] == tracing.run_span_id(run.pk)]
    assert [(span["status"], span["error_code"]) for span in roots] == [(status, error)]


@every_ending
def test_ends_through_one_function_with_the_run_locked(
    connector, make_flow, start, settle, monkeypatch, answers, status, event, error
):
    ended = []
    real = finalize.end_run

    def end_run(run, *args, **fields):
        with CaptureQueriesContext(connection) as queries:
            real(run, *args, **fields)
        ended.append((run.pk, [query["sql"] for query in queries]))

    monkeypatch.setattr(finalize, "end_run", end_run)
    FakeSender.queue.extend(answers)
    run = start(make_flow(FLOW))
    settle()

    run.refresh_from_db()
    assert run.status == status
    assert [pk for pk, _ in ended] == [run.pk]
    lock, update = [sql for sql in ended[0][1] if "flowrun" in sql]
    assert lock.startswith("SELECT") and lock.endswith("FOR UPDATE")
    assert update.startswith("UPDATE")


@pytest.mark.django_db(transaction=True)
def test_nothing_is_final_when_the_transaction_fails(claimed, told, monkeypatch):
    sent, spans = told

    def broken(*args):
        raise RuntimeError("lost the connection")

    with monkeypatch.context() as patch, pytest.raises(RuntimeError):
        patch.setattr(events, "emit", broken)
        finalize.end_run(claimed, claimed.claim_epoch, RunStatus.SUCCEEDED)

    stored = FlowRun.objects.get(pk=claimed.pk)
    assert (stored.status, stored.finished_at) == (RunStatus.RUNNING, None)
    assert (sent, spans) == ([], [])

    finalize.end_run(stored, stored.claim_epoch, RunStatus.SUCCEEDED)

    stored.refresh_from_db()
    assert stored.status == RunStatus.SUCCEEDED
    assert sent == [(events.RUN_COMPLETED, str(stored.pk))]
    assert len(spans) == 1


@pytest.mark.django_db(transaction=True)
def test_only_one_of_two_workers_ends_the_run(claimed, told):
    sent, _ = told
    together = threading.Barrier(2)
    results = {}

    def end(status):
        run = FlowRun.objects.get(pk=claimed.pk)
        together.wait(timeout=10)
        try:
            finalize.end_run(run, claimed.claim_epoch, status)
            results[status] = "ended"
        except finalize.StaleClaim:
            results[status] = "refused"
        finally:
            connection.close()

    statuses = [RunStatus.SUCCEEDED, RunStatus.FAILED]
    workers = [threading.Thread(target=end, args=(status,)) for status in statuses]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(timeout=10)

    assert sorted(results.values()) == ["ended", "refused"]
    claimed.refresh_from_db()
    assert results[claimed.status] == "ended"
    assert len(sent) == 1


@pytest.mark.parametrize(
    ("_case", "change", "epoch"),
    [
        ("claimed_by_another_worker", {}, -1),
        *[(f"already_{status}", {"status": status}, 0) for status in TERMINAL_RUN_STATUSES],
    ],
)
def test_refuses_a_run_that_is_not_the_workers_to_end(claimed, _case, change, epoch):
    FlowRun.objects.filter(pk=claimed.pk).update(outcome="before", **change)
    before = FlowRun.objects.values().get(pk=claimed.pk)

    with pytest.raises(finalize.StaleClaim):
        finalize.end_run(claimed, claimed.claim_epoch + epoch, RunStatus.FAILED, outcome="after")

    assert FlowRun.objects.values().get(pk=claimed.pk) == before


@pytest.mark.django_db(transaction=True)
def test_failing_sink_changes_nothing_else(
    connector, make_flow, start, settle, told, settings, caplog
):
    _, spans = told
    calls = []

    def sink(name, run_pk):
        calls.append(run_pk)
        raise RuntimeError("sink is down")

    settings.RULE_ENGINE_EVENT_SINK = sink
    FakeSender.default = OK
    run = start(make_flow(FLOW))
    settle()
    settle()

    run.refresh_from_db()
    assert run.status == RunStatus.SUCCEEDED
    assert calls == [str(run.pk)]
    assert len([s for s in spans if s["span_id"] == tracing.run_span_id(run.pk)]) == 1
    assert "sink is down" in caplog.text
    assert f"{events.RUN_COMPLETED} of run {run.pk}" in caplog.text


# ------------------------------------------------------------------------- nobody else does


def _final_status_uses(source: str) -> list[int]:
    """Lines that name a final run status, other than to hand it to ``_end_run``."""
    tree = ast.parse(source)
    handed_over = {
        id(argument)
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and getattr(node.func, "id", "") == "_end_run"
        for argument in node.args
    }
    return [
        node.lineno
        for node in ast.walk(tree)
        if id(node) not in handed_over
        and (
            (
                isinstance(node, ast.Attribute)
                and getattr(node.value, "id", getattr(node.value, "attr", "")) == "RunStatus"
                and node.attr in TERMINAL_RUN_STATUSES
            )
            or any(
                name == "status" and getattr(value, "value", None) in TERMINAL_RUN_STATUSES
                for name, value in _given_names(node)
            )
        )
    ]


def _given_names(node: ast.AST) -> list[tuple[str, ast.AST]]:
    """``(name, value)`` for ``f(name=value)``, ``x.name = value`` and ``{"name": value}``."""
    if isinstance(node, ast.keyword):
        return [(node.arg or "", node.value)]
    if isinstance(node, ast.Assign):
        return [(getattr(target, "attr", ""), node.value) for target in node.targets]
    if isinstance(node, ast.Dict):
        keys = [getattr(key, "value", "") for key in node.keys]
        return list(zip(keys, node.values, strict=True))
    return []


def test_no_other_code_ends_a_run():
    found = {
        str(path.relative_to(ROOT)): lines
        for package in (*ENGINE_PACKAGES, "flow_temporal")
        for path in (ROOT / package).rglob("*.py")
        if (lines := _final_status_uses(path.read_text()))
    }

    # models.py defines the statuses, finalize.py chooses the event for one of them.
    assert set(found) == {"flow_core/models.py", "flow_core/execution/finalize.py"}


@pytest.mark.parametrize(
    "source",
    [
        "_fenced(cursor, status=RunStatus.FAILED)",
        "run.status = models.RunStatus.SUCCEEDED",
        "FlowRun.objects.update(status='COMPENSATED')",
        "run.status = 'FAILED'",
        "FlowRun.objects.update(**{'status': 'FAILED'})",
    ],
)
def test_search_finds_a_write(source):
    assert _final_status_uses(source) == [1]


# ------------------------------------------------------------------------------ lock order


def test_failing_run_is_locked_before_its_branches(
    connector, make_flow, start, settle, time_travel
):
    """A branch that ends locks the run first and then itself. The other order can deadlock."""
    fork = {
        "type": "parallel",
        "branches": {"a": {"start": "wait_a"}, "b": {"start": "wait_b"}},
        "next": "done",
    }
    flow = make_flow(
        {
            "start": "fork",
            "limits": {"deadline_seconds": 60},
            "steps": {
                "fork": fork,
                "wait_a": {"type": "delay", "seconds": 600, "next": "end_a"},
                "wait_b": {"type": "delay", "seconds": 600, "next": "end_b"},
                "end_a": {"type": "branch_end"},
                "end_b": {"type": "branch_end"},
                "done": {"type": "end", "outcome": "ok"},
            },
        }
    )
    run = start(flow)
    settle()
    time_travel(61)
    claimed = runner._claim_run(run.pk)

    with CaptureQueriesContext(connection) as queries:
        runner.run_claimed(claimed)

    run.refresh_from_db()
    assert (run.status, run.error_code) == (RunStatus.FAILED, "RUN_DEADLINE_EXCEEDED")
    order = [
        "run" if "flowrun" in sql else "branches"
        for sql in (query["sql"] for query in queries)
        if sql.endswith("FOR UPDATE") or sql.startswith('UPDATE "rule_engine_flowbranchrun"')
    ]
    assert order[:2] == ["run", "branches"]
