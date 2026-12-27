"""The semantics run in the sandbox of Temporal's SDK, which refuses impure code (AD-3), while
the package itself does not depend on Temporal (AD-39)."""

import asyncio
import base64
import json
import subprocess
import sys
import tomllib
from pathlib import Path

from temporalio.client import WorkflowHistory
from temporalio.worker import Replayer

from .import_scan import imports_of, modules_in
from .sandbox_flow import Decisions, Random, decisions

ROOT = Path(__file__).parent.parent
STARTED_AT = "2026-01-01T00:00:00Z"


def _failure_in_sandbox(workflow: type, argument: dict) -> str | None:
    """Replays the first task of a run. This needs no server, and the sandbox is the default."""

    def text(value: str) -> str:
        return base64.b64encode(value.encode()).decode()

    queue = {"name": "none", "kind": "TASK_QUEUE_KIND_NORMAL"}
    argument_payload = {
        "metadata": {"encoding": text("json/plain")},
        "data": text(json.dumps(argument)),
    }
    started = {
        "workflowType": {"name": workflow.__name__},
        "taskQueue": queue,
        "input": {"payloads": [argument_payload]},
        "originalExecutionRunId": "run",
    }
    events = [
        ("WORKFLOW_EXECUTION_STARTED", {"workflowExecutionStartedEventAttributes": started}),
        ("WORKFLOW_TASK_SCHEDULED", {"workflowTaskScheduledEventAttributes": {"taskQueue": queue}}),
        ("WORKFLOW_TASK_STARTED", {"workflowTaskStartedEventAttributes": {"scheduledEventId": 2}}),
        (
            "WORKFLOW_TASK_COMPLETED",
            {"workflowTaskCompletedEventAttributes": {"scheduledEventId": 2, "startedEventId": 3}},
        ),
        (
            "WORKFLOW_EXECUTION_COMPLETED",
            {"workflowExecutionCompletedEventAttributes": {"workflowTaskCompletedEventId": 4}},
        ),
    ]
    history = {
        "events": [
            {"eventId": number, "eventTime": STARTED_AT, "eventType": f"EVENT_TYPE_{name}", **rest}
            for number, (name, rest) in enumerate(events, start=1)
        ]
    }

    async def replay():
        return await Replayer(workflows=[workflow]).replay_workflow(
            WorkflowHistory.from_json("flow", history), raise_on_replay_failure=False
        )

    failure = asyncio.run(replay()).replay_failure
    return failure and str(failure)


def test_semantics_give_the_same_results_in_the_sandbox():
    expected = decisions()

    assert expected == {
        "compute": {"price_with_tax": 22},
        "decision": "big",
        "join": "ok",
        "retry": {"retry": True, "delay_seconds": 10.0, "reason": ""},
    }
    assert _failure_in_sandbox(Decisions, expected) is None


def test_a_different_result_in_the_sandbox_is_reported():
    assert "different in the sandbox" in _failure_in_sandbox(Decisions, {})


def test_sandbox_is_active():
    failure = _failure_in_sandbox(Random, {})

    assert "RestrictedWorkflowAccessError" in failure
    assert "random.random" in failure


# --------------------------------------------------------------- the package without Temporal


def test_temporal_is_an_optional_dependency_only():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    lists = {"": project["dependencies"], **project["optional-dependencies"]}

    assert "dynamic" not in project
    assert [
        extra for extra, names in lists.items() if any("temporalio" in name for name in names)
    ] == ["temporal", "dev"]


def test_no_module_imports_temporal():
    modules = modules_in("rule_engine", ROOT)

    assert "rule_engine.engine.runner" in modules
    assert [
        (module, name)
        for module in modules
        for name in imports_of(module, ROOT)
        if name.split(".")[0] == "temporalio"
    ] == []


def test_no_module_reaches_temporal_through_another_package():
    code = """
import importlib, sys
import django
django.setup()
for module in sys.argv[1:]:
    try:
        importlib.import_module(module)
    except ModuleNotFoundError as error:
        if error.name != "celery":  # an optional extra
            raise
print([name for name in sys.modules if name.split(".")[0] == "temporalio"])
"""
    result = subprocess.run(
        [sys.executable, "-c", code, *modules_in("rule_engine", ROOT)],
        capture_output=True,
        text=True,
        cwd=ROOT,
        env={"DJANGO_SETTINGS_MODULE": "tests.settings", "PYTHONPATH": str(ROOT)},
        timeout=60,
    )

    assert (result.stdout.strip(), result.returncode) == ("[]", 0), result.stderr
