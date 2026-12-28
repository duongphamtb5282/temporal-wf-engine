"""The scenarios of the conformance suite on the workflow, with a small model of the outside in
the place of the real activities. TMP-08 runs them with the real ones."""

import json
from collections import deque
from typing import Any

import pytest

from flow_common.errors import ErrorCategory, Failure
from flow_core.domain.schema.definition import parse_definition
from flow_core.domain.semantics import effects, steps, versions
from flow_core.domain.semantics.paths import resolve_structure
from flow_core.domain.semantics.retry import Outcome, decide_retry, status_category
from flow_temporal.messages import StepFailure, StepResult, StepStatus, UndoResult

from .conformance.harness import (
    Cancel,
    Result,
    Scenario,
    Signal,
    StillWaiting,
    Wait,
    _by_branch,
    assert_same,
)
from .conformance.scenarios import SCENARIOS
from .temporal_world import LIMITS, World, describe, steps_of


class Middle:
    def uniform(self, low, high):
        return (low + high) / 2


class Outside(World):
    """Actions, services and a broker as the scenarios expect them."""

    def __init__(self, scenario: Scenario, version: int):
        super().__init__()
        self.flow = parse_definition(scenario.definition)
        self.input = scenario.input
        self.safe = version >= versions.SAFE_UNDO
        self.responses = {name: deque(items) for name, items in scenario.responses.items()}
        self.effects: list[str] = []
        self.rows = 0

    def usual(self, name: str, call: Any) -> Any:
        if name in ("begin_run", "finalize_run", "check_wait", "resolve_step"):
            return super().usual(name, call)
        step = self.flow.steps[call.step]
        context = {"input": self.input, "vars": call.vars}
        if name == "run_action":
            return self._act(step, context)
        if name == "queue_message":
            body = json.dumps(resolve_structure(step.payload, context))
            self.effects.append(f"{step.topic} {resolve_structure(step.key, context)} {body}")
            return StepResult(status=StepStatus.SUCCEEDED)
        if name == "send_request":
            return self._request(step, context, call.attempt)
        return self._undo(step, context, call)

    def _run_action(self, action: str, values: dict[str, Any]) -> dict[str, Any]:
        if action == "test.reserve":
            self.effects.append(f"reserve {values['sku']}")
            return {"reservation_id": f"res-{values['sku']}"}
        if action == "test.release":
            self.effects.append(f"release {values['reservation_id']}")
        if action == "test.write":
            self.effects.append("write write")
            self.rows += 1
            return {"name": "write"}
        return {"rows": self.rows}

    def _act(self, step, context) -> StepResult:
        before = self.rows
        output = self._run_action(step.action, resolve_structure(step.with_, context))
        try:
            saved = steps.save(step.save, output, {})
        except steps.StepFailed as failed:
            if self.safe:
                self.rows = before
            return _failed(failed.failure)
        return StepResult(status=StepStatus.SUCCEEDED, saved=saved)

    def _send(self, spec, context) -> tuple[dict[str, Any], Failure | None]:
        resolve_structure(spec.body, context)  # raises if the workflow left a variable out
        self.effects.append(f"{spec.method} {spec.path}")
        answers = self.responses.get(spec.path.removeprefix("/api/"))
        if not answers:
            return {"status": 200, "body": {}}, None
        answer = answers.popleft()
        failure = None
        if answer.status >= 300:
            failure = Failure(f"HTTP_{answer.status}", status_category(answer.status))
        return {"status": answer.status, "body": json.loads(answer.body)}, failure

    def _request(self, step, context, attempt) -> StepResult:
        response, failure = self._send(step, context)
        status = response["status"]
        if failure is None:
            saved = steps.save(step.save, response, {})
            return StepResult(status=StepStatus.SUCCEEDED, saved=saved, http_status=status)
        retry = _decide(step, attempt, status, failure)
        if retry.retry:
            again = _failed(failure, status=StepStatus.RETRY, http_status=status)
            return again.model_copy(update={"delay_seconds": retry.delay_seconds})
        uncertain = (
            self.safe
            and effects.changes_something(step.method)
            and not effects.had_no_effect(sent=True, status=status)
        )
        if uncertain and step.confirm:
            response, no_answer = self._send(step.confirm_request(), context)
            if no_answer is None:
                saved = steps.save(step.save, response, {})
                return StepResult(status=StepStatus.SUCCEEDED, saved=saved, http_status=200)
        return _failed(failure, http_status=status, uncertain=uncertain)

    def _undo(self, step, context, call) -> UndoResult:
        if call.uncertain and step.confirm:
            response, failure = self._send(step.confirm_request(), context)
            if failure is None:
                saved = steps.save(step.save, response, {})
                return UndoResult(kind="CONFIRM", status="SUCCEEDED", saved=saved, starts_over=True)
            if response["status"] == 404:
                return UndoResult(kind="COMPENSATION", status="SKIPPED", starts_over=True)
        context["vars"] = {**call.vars, **call.saved}
        undo = step.compensate
        if undo.type == "action":
            self._run_action(undo.action, resolve_structure(undo.with_, context))
            return UndoResult(kind="COMPENSATION", status="SUCCEEDED", starts_over=True)
        _, failure = self._send(undo, context)
        result = UndoResult(kind="COMPENSATION", status="SUCCEEDED", starts_over=True)
        if failure is not None:
            said = StepFailure(code=failure.code, category=failure.category.value)
            result = UndoResult(kind="COMPENSATION", status="FAILED", failure=said)
        return result


def _failed(failure: Failure, status: StepStatus = StepStatus.FAILED, **extra: Any) -> StepResult:
    said = StepFailure(code=failure.code, category=failure.category.value)
    return StepResult(status=status, failure=said, **extra)


def _decide(step, attempt, status, failure):
    return decide_retry(
        step.retry,
        attempt=attempt,
        outcome=Outcome("response", status=status, category=ErrorCategory(failure.category)),
        method=step.method,
        idempotent=step.idempotent,
        max_attempts=10,
        max_delay_seconds=3600,
        now=None,
        rng=Middle(),
    )


def _play(scenario: Scenario):
    async def during(game):
        await game.settle()
        moment = 0
        for event in scenario.then:
            before = await game.state()
            if isinstance(event, (Wait, StillWaiting)):
                moment += event.seconds
                await game.advance_to(moment)
            elif isinstance(event, Cancel):
                await game.cancel()
            else:
                await game.signal(event.name, event.payload)
            if isinstance(event, StillWaiting):
                after = await game.state()
                assert await game.is_open(), f"ended within {event}"
                assert steps_of(after.trail) == steps_of(before.trail), f"a step within {event}"

    return during


def _first_signal(scenario: Scenario):
    """What happens before any work arrives together with the start."""
    if not scenario.before:
        return {}
    [event] = scenario.before
    assert isinstance(event, Signal)
    message = {"id": 1, "name": event.name, "payload": event.payload}
    return {"first": ("deliver_signal", [{**message, "received_at": "2026-01-01T00:00:00Z"}])}


@pytest.mark.parametrize(
    ("scenario", "version"),
    [
        pytest.param(scenario, version, id=f"{scenario.name}-v{version}")
        for scenario in SCENARIOS
        for version in scenario.semantics_versions
    ],
)
def test_scenario(temporal, scenario, version):
    outside = Outside(scenario, version)

    run = temporal.play(
        scenario.definition,
        outside,
        _play(scenario),
        input=scenario.input,
        version=version,
        limits=LIMITS,
        **_first_signal(scenario),
    )

    final = run.final
    rows = describe(run.trail)
    places = [
        f"{step.branch}/{step.step}" if step.branch else step.step for step in run.trail.steps
    ]
    kinds = list(zip(run.trail.steps, places, strict=True))
    failed_undo = final.status == "COMPENSATION_FAILED"
    result = Result(
        status=final.status,
        outcome=final.outcome,
        output=final.output,
        error_code=run.code,
        steps=_by_branch(place for step, place in kinds if step.kind == "FORWARD"),
        undone=tuple(
            place
            for step, place in kinds
            if step.kind == "COMPENSATION" and step.status == "SUCCEEDED"
        ),
        events=("run.compensation_failed" if failed_undo else "run.completed",),
        spans=_by_branch([*rows, f"run {final.status} {run.code}".rstrip()]),
        effects=tuple(sorted(outside.effects)),
    )
    assert_same(result, scenario.expected)
    assert final.needs_attention is (failed_undo or scenario.name in NEED_ATTENTION)


NEED_ATTENTION = {
    "nothing_is_undone_after_a_final_step",
    "nothing_is_undone_after_an_uncertain_final_step",
}
