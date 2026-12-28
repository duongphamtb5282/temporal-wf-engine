"""Stored histories of synthetic runs still replay (AD-13, TMP-09)."""

import asyncio
import json
from typing import get_args

import pytest
from temporalio.client import WorkflowHistory
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.worker import Replayer

from flow_core.domain.schema.definition import Step, parse_definition
from flow_temporal import sizes
from flow_temporal.workflow import FlowRunWorkflow

from .conformance.scenarios import SCENARIOS
from .replay.record import CONTINUED, HERE, MAX_EVENTS_OF_CONTINUED

CORPUS = sorted(HERE.glob("*.json"))


def _replay(stored: dict) -> None:
    history = WorkflowHistory.from_json(stored["workflow_id"], stored["history"])
    replayer = Replayer(workflows=[FlowRunWorkflow], data_converter=pydantic_data_converter)
    asyncio.run(replayer.replay_workflow(history))


@pytest.mark.parametrize("path", CORPUS, ids=lambda path: path.stem)
def test_stored_history_replays(path, monkeypatch):
    if path.stem.startswith(CONTINUED):
        monkeypatch.setattr(sizes, "MAX_EVENTS", MAX_EVENTS_OF_CONTINUED)

    _replay(json.loads(path.read_text()))


def test_the_corpus_covers_every_step_type_undo_and_continue_as_new():
    names = {path.stem.rsplit("--", 1)[0] for path in CORPUS}
    steps = [
        step
        for scenario in SCENARIOS
        if scenario.name in names
        for step in parse_definition(scenario.definition).steps.values()
    ]

    assert {type(step) for step in steps} == set(get_args(get_args(Step)[0]))
    assert any(getattr(step, "compensate", None) for step in steps)
    assert len([path for path in CORPUS if path.stem.startswith(CONTINUED)]) >= 2


def test_another_order_of_commands_fails():
    for path in CORPUS:
        text = path.read_text()
        if '"run_action"' in text and not path.stem.startswith(CONTINUED):
            break
    else:
        raise AssertionError("no history runs an action")

    with pytest.raises(Exception, match="(?i)nondeterminism"):
        _replay(json.loads(text.replace('"run_action"', '"queue_message"', 1)))
