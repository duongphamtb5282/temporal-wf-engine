"""Every runtime must give the same result for the same flow (AD-14)."""

from collections.abc import Iterable
from dataclasses import fields, replace
from typing import Any, get_args

import pytest

from flow_core.domain.schema.definition import Join, Step, parse_definition
from flow_core.domain.semantics import versions

from .harness import RUNTIMES, Result, assert_same
from .scenarios import SCENARIOS


def cases(runtimes: Iterable[str]) -> list[Any]:
    return [
        pytest.param(runtime, scenario, version, id=f"{runtime}-{scenario.name}-v{version}")
        for runtime in runtimes
        for scenario in SCENARIOS
        for version in scenario.semantics_versions
    ]


@pytest.mark.parametrize(("runtime", "scenario", "semantics_version"), cases(RUNTIMES))
def test_scenario(runtime, scenario, semantics_version, connector, make_flow, time_travel):
    flow = make_flow(scenario.definition, semantics_version=semantics_version)

    result = RUNTIMES[runtime](flow, scenario, time_travel)

    assert_same(result, scenario.expected)


CHANGED = {
    "status": "FAILED",
    "outcome": "other",
    "output": {"other": 1},
    "error_code": "OTHER",
    "steps": ("other",),
    "undone": ("other",),
    "events": (),
    "spans": (),
    "effects": (),
}


@pytest.mark.parametrize("name", [item.name for item in fields(Result)])
def test_comparison_names_the_field_that_differs(name):
    """A field added to ``Result`` without a row in ``CHANGED`` fails here."""
    result = SCENARIOS[-1].expected

    with pytest.raises(AssertionError) as failure:
        assert_same(result, replace(result, **{name: CHANGED[name]}))

    lines = str(failure.value).splitlines()
    assert [line.split(":")[0] for line in lines if ": expected " in line] == [name]


@pytest.mark.parametrize(("expected", "actual"), [(1, 1.0), (1, True), (1, "1")])
def test_comparison_tells_types_apart(expected, actual):
    result = Result(status="SUCCEEDED", output={"v": expected})

    with pytest.raises(AssertionError, match="^output: "):
        assert_same(replace(result, output={"v": actual}), result)


def _steps_in_use() -> list[Any]:
    return [
        step
        for scenario in SCENARIOS
        for step in parse_definition(scenario.definition).steps.values()
    ]


def test_every_step_type_has_a_scenario():
    step_types = set(get_args(get_args(Step)[0]))

    assert {type(step) for step in _steps_in_use()} == step_types


def test_every_join_policy_has_a_scenario():
    policies = set(get_args(Join.model_fields["policy"].annotation))

    assert {step.join.policy for step in _steps_in_use() if hasattr(step, "join")} == policies


def test_scenario_names_are_unique():
    names = [scenario.name for scenario in SCENARIOS]

    assert len(names) == len(set(names))


def test_postgres_is_the_only_runtime():
    assert list(RUNTIMES) == ["postgres"]


def test_every_scenario_is_collected_for_every_runtime():
    collected = [case.values for case in cases([*RUNTIMES, "fake"])]

    assert collected == [
        (runtime, scenario, version)
        for runtime in ("postgres", "fake")
        for scenario in SCENARIOS
        for version in scenario.semantics_versions
    ]


def test_every_semantics_version_has_scenarios():
    versions_in_use = {version for item in SCENARIOS for version in item.semantics_versions}

    assert versions_in_use == set(range(1, versions.LATEST + 1))
