"""Writes the corpus of stored histories again, from synthetic runs (AD-13, TMP-09):

    TEMPORAL_TEST_SERVER=/path/to/server python -m tests.replay.record

Do this only when a change of the histories is meant, for example with ``workflow.patched``. A
history that no longer replays means that runs in progress would stop."""

import json
import os
from pathlib import Path

import django

HERE = Path(__file__).parent
# A history with this in its name was made with a low limit of events, and needs it again.
CONTINUED = "continued_as_new"
MAX_EVENTS_OF_CONTINUED = 5


def main() -> None:
    os.environ.setdefault("DJANGO_SETTINGS_MODULE", "tests.settings")
    django.setup()

    from flow_core.domain.schema.definition import parse_definition
    from flow_temporal import sizes

    from ..conformance.scenarios import SCENARIOS
    from ..temporal_server import TEST_SERVER
    from ..temporal_world import LIMITS, Temporal
    from ..test_temporal_scenarios import Outside, _first_signal, _play

    for old in HERE.glob("*.json"):
        old.unlink()
    temporal = Temporal(str(TEST_SERVER))
    try:
        covered: set[str] = set()
        for scenario in SCENARIOS:
            if 2 not in scenario.semantics_versions:
                continue
            steps = parse_definition(scenario.definition).steps.values()
            kinds = {step.type for step in steps}
            if any(getattr(step, "compensate", None) for step in steps):
                kinds.add("undo")
            if kinds <= covered:
                continue
            run = temporal.play(
                scenario.definition,
                Outside(scenario, 2),
                _play(scenario),
                input=scenario.input,
                version=2,
                limits=LIMITS,
                **_first_signal(scenario),
            )
            covered |= kinds
            _store(scenario.name, run.histories)

        sizes.MAX_EVENTS = MAX_EVENTS_OF_CONTINUED
        act = {"type": "action", "action": "do"}
        run = temporal.play(
            {
                "start": "a",
                "steps": {
                    "a": {**act, "next": "b"},
                    "b": {**act, "next": "c"},
                    "c": {**act, "next": "done"},
                    "done": {"type": "end", "outcome": "ok"},
                },
            }
        )
        _store(CONTINUED, run.histories)
    finally:
        temporal.close()


def _store(name: str, histories) -> None:
    for number, history in enumerate(histories):
        stored = {"workflow_id": history.workflow_id, "history": json.loads(history.to_json())}
        (HERE / f"{name}--{number}.json").write_text(json.dumps(stored, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
