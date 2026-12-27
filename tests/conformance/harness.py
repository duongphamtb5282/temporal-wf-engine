"""Runs one flow on one runtime and reports what a flow author can observe.

A scenario holds no engine detail: it says what is done to a run and what must come out. Each
runtime turns that into a ``Result``, so every runtime is held to the same expected values."""

import json
from collections import deque
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field, fields
from itertools import groupby
from typing import Any
from urllib.parse import urlsplit

from django.test import TestCase, override_settings

from rule_engine import tracing
from rule_engine.engine import service
from rule_engine.engine.scheduler import run_until_idle
from rule_engine.models import (
    TERMINAL_RUN_STATUSES,
    Flow,
    FlowRun,
    FlowStepRun,
    StepKind,
    StepStatus,
)

from .. import actions, hooks
from ..conftest import PRINCIPAL
from ..fakes import FakeSender


@dataclass(frozen=True)
class Signal:
    name: str
    payload: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Wait:
    seconds: int


@dataclass(frozen=True)
class StillWaiting:
    """Time passes, but too little: the run must not have ended or taken a step."""

    seconds: int


@dataclass(frozen=True)
class Cancel:
    """An operator cancels the run."""


Event = Signal | Wait | StillWaiting | Cancel


@dataclass(frozen=True)
class Result:
    """What every runtime must agree on: the eight fields of AD-14, and the effects.

    ``steps`` and ``undone`` list every attempt in the order it was recorded, as ``step`` or
    ``fork:branch/step``. ``undone`` holds only the undos that succeeded. ``spans`` are written
    ``step#attempt STATUS CODE``, with ``undo`` in front for an undo,
    ``confirm`` for the question before it, and ``run`` for the span of
    the whole run. Branches may run in any order, so their steps and spans are listed branch by
    branch.

    ``effects`` is what reached the outside: action calls, HTTP requests and messages. It is
    sorted, because ``steps`` and ``undone`` already hold the order."""

    status: str
    outcome: str = ""
    output: Any = field(default_factory=dict)
    error_code: str = ""
    steps: tuple[str, ...] = ()
    undone: tuple[str, ...] = ()
    events: tuple[str, ...] = ("run.completed",)
    spans: tuple[str, ...] = ()
    effects: tuple[str, ...] = ()


PREFIXES = {StepKind.FORWARD: "", StepKind.COMPENSATION: "undo ", StepKind.CONFIRM: "confirm "}


@dataclass(frozen=True)
class Scenario:
    """``before`` happens after the start and before any work; the run is worked on until it
    waits or ends, and again after each event of ``then``. ``responses`` holds the HTTP answers
    for each path below ``/api/``. The result must be the same for each of
    ``semantics_versions``; behaviour that changed has one scenario before and one after."""

    name: str
    definition: dict[str, Any]
    expected: Result
    input: dict[str, Any] = field(default_factory=dict)
    responses: dict[str, tuple[Any, ...]] = field(default_factory=dict)
    before: tuple[Event, ...] = ()
    then: tuple[Event, ...] = ()
    semantics_versions: tuple[int, ...] = (1, 2)


Advance = Callable[[int], None]
Runtime = Callable[[Flow, Scenario, Advance], Result]


def assert_same(actual: Result, expected: Result) -> None:
    """Fail with the name and both values of every field that differs.

    Values are compared as JSON, because ``42 == 42.0`` and ``1 == True`` in Python."""
    differences = [
        f"{item.name}: expected {getattr(expected, item.name)!r}, got {getattr(actual, item.name)!r}"
        for item in fields(Result)
        if _as_json(getattr(actual, item.name)) != _as_json(getattr(expected, item.name))
    ]
    assert not differences, "\n".join(differences)


def _as_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True)


def run_on_postgres(flow: Flow, scenario: Scenario, advance: Advance) -> Result:
    hooks.SENT_MESSAGES.clear()
    FakeSender.routes = {f"/api/{path}": deque(items) for path, items in scenario.responses.items()}
    events: list[tuple[str, str]] = []
    spans: list[dict[str, Any]] = []
    hooks_on = override_settings(
        RULE_ENGINE_EVENT_SINK=lambda name, run_pk: events.append((name, run_pk)),
        RULE_ENGINE_TRACE_EXPORTER=spans.append,
    )
    with hooks_on, TestCase.captureOnCommitCallbacks(execute=True):
        run = service.start_run(flow.scope, flow.slug, scenario.input, principal=PRINCIPAL)
        for event in scenario.before:
            _apply(run, event, advance)
        run_until_idle()
        for event in scenario.then:
            steps_before = run.steps.count()
            _apply(run, event, advance)
            run_until_idle()
            if isinstance(event, StillWaiting):
                run.refresh_from_db()
                assert run.status not in TERMINAL_RUN_STATUSES, f"ended within {event}"
                assert run.steps.count() == steps_before, f"took a step within {event}"
    run.refresh_from_db()
    rows = list(run.steps.order_by("pk"))
    _assert_linked(run, events, spans, rows)
    places = {_span_id(row): _place(row) for row in rows}
    return Result(
        status=run.status,
        outcome=run.outcome,
        output=run.output,
        error_code=run.error_code,
        steps=_by_branch(_place(row) for row in rows if row.kind == StepKind.FORWARD),
        undone=tuple(
            _place(row)
            for row in rows
            if row.kind == StepKind.COMPENSATION and row.status == StepStatus.SUCCEEDED
        ),
        events=tuple(name for name, _ in events),
        spans=_by_branch(_describe(span, places) for span in spans),
        effects=_effects(),
    )


def _apply(run: FlowRun, event: Event, advance: Advance) -> None:
    if isinstance(event, (Wait, StillWaiting)):
        advance(event.seconds)
    elif isinstance(event, Cancel):
        service.cancel_run(run.scope, run.pk, principal=hooks.OPERATOR)
    else:
        service.send_signal(run.scope, run.pk, event.name, event.payload, principal=PRINCIPAL)


def _assert_linked(
    run: FlowRun,
    events: list[tuple[str, str]],
    spans: list[dict[str, Any]],
    rows: list[FlowStepRun],
) -> None:
    """Every event names the run. Every recorded attempt has one span, below that of the run."""
    assert {pk for _, pk in events} <= {str(run.pk)}
    assert {span["trace_id"] for span in spans} <= {run.trace_id}
    run_span = tracing.run_span_id(run.pk)
    step_spans = [span["span_id"] for span in spans if span["kind"] != tracing.RUN_KIND]
    assert sorted(step_spans) == sorted(_span_id(row) for row in rows)
    for span in spans:
        if span["kind"] == tracing.RUN_KIND:
            assert (span["span_id"], span["parent_span_id"]) == (run_span, run.parent_span_id)
        else:
            assert span["parent_span_id"] == run_span


def _span_id(row: FlowStepRun) -> str:
    return tracing.span_id(row.run_id, row.branch_key, row.step_key, row.kind, row.attempt)


def _place(row: FlowStepRun) -> str:
    return f"{row.branch_key}/{row.step_key}" if row.branch_key else row.step_key


def _describe(span: dict[str, Any], places: dict[str, str]) -> str:
    if span["kind"] == tracing.RUN_KIND:
        name = "run"
    else:
        name = f"{PREFIXES[span['kind']]}{places[span['span_id']]}#{span['attempt']}"
    return f"{name} {span['status']} {span['error_code']}".rstrip()


def _by_branch(entries: Iterable[str]) -> tuple[str, ...]:
    """Group neighbouring ``fork:branch/...`` entries by branch, keeping the order in each."""

    def branch(entry: str) -> str:
        return entry.split("/")[0] if "/" in entry else ""

    ordered: list[str] = []
    for _, group in groupby(entries, key=lambda entry: branch(entry) != ""):
        ordered += sorted(group, key=branch)
    return tuple(ordered)


def _effects() -> tuple[str, ...]:
    calls = [" ".join(call) for call in actions.CALLS]
    requests = [f"{call.method} {urlsplit(call.url).path}" for call in FakeSender.calls]
    messages = [
        f"{message.topic} {message.key} {_as_json(message.value)}"
        for message in hooks.SENT_MESSAGES
    ]
    return tuple(sorted([*calls, *requests, *messages]))


RUNTIMES: dict[str, Runtime] = {"postgres": run_on_postgres}
